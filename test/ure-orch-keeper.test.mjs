/**
 * URE/T-U36：预编排/keeper 合并（orchestration 配置段 → keeper_compose / keeper_learn / keeper_guard + guard）。
 *
 * 覆盖任务书 C1–C5：
 *  C1 配置门控：缺省 5 工具不变；dagToolsEnabled:true → 8；orchestration.toolsEnabled:true → 8（含 3 keeper_*）；
 *     非法 orchestration 配置 → E_CONFIG_INVALID；guard.enabled 且规则非空但宿主无 guard → E_FLOW_CONFIG fail-closed；
 *     guard 安装失败同样 fail-closed。
 *  C2 compose：三种 pattern 的现代 DSL 产物经 flow-core compile 通过、拓扑与 keeper 语义一致、runPrompt 可读；
 *     custom 自定义；坏 vars / angles / pattern / playbook id 负例；失败结果不返回 flow / runPrompt；审计副本落盘。
 *  C3 playbook：旧 fixture（dslVersion 0.1）可读可 compose；从真实 flow run journal 固化；get/list；
 *     非 succeeded 拒绝且 force 可破；篡改 journal → verifyJournal 拒绝；路径穿越/非法 id；覆盖保护；坏文件显式列出。
 *  C4 guard：dry-run 记日志放行 / enforce 拒绝；日志脱敏与截断；非法正则装载期拒；
 *     toolsEnabled:false 时 guard 仍独立注册（可 keeper_guard 查询）；与 dag guard 并存；limit 边界；日志坏行忽略。
 *  C5 无回归：flow_* / dag_* 工具集合与行为在 orchestration 缺省/开启时不变。
 *
 * 夹具：真 flow-core 引擎 + 受控 fake executor（不起真会话）；工具面经 createFlowTools/createKeeperTools，
 * 注册路径经 index.js 的 apply（fake ctx，含多 guard 数组模拟宿主 guard 叠加）。
 */

import { test } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'

import { apply } from '../index.js'
import { createFlowTools, createRunSlotContext } from '../lib/tools.js'
import { parseOrchestration } from '../lib/orch-config.js'
import { createKeeperTools } from '../lib/orch-tools.js'
import * as flowCore from '../flow-core/index.js'

const FIXTURE_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), 'fixtures', 'orch')
const OLD_FIXTURE = path.join(FIXTURE_DIR, 'run-r-20261205032133-bxxy.json')

const FLOW_TOOL_NAMES = ['flow_list', 'flow_resume', 'flow_run', 'flow_send', 'flow_status']
const DAG_TOOL_NAMES = ['dag_cancel', 'dag_run', 'dag_status', 'dag_subplan_run']
const KEEPER_TOOL_NAMES = ['keeper_compose', 'keeper_guard', 'keeper_learn']

// ===================== 通用夹具 =====================

function makeCtx({ withGuard = true, guardThrows = false } = {}) {
  const tools = new Map()
  const guards = []
  const logs = []
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
      ...(withGuard
        ? {
            guard(fn) {
              if (guardThrows) throw new Error('guard boom')
              guards.push(fn)
              return () => {
                const index = guards.indexOf(fn)
                if (index >= 0) guards.splice(index, 1)
              }
            },
          }
        : {}),
    },
    subagents: {
      list: () => ['spawn'],
      getProvider: (name) => (name === 'spawn' ? { name: 'spawn' } : undefined),
      startActivation: async () => ({ childId: 'c', result: Promise.resolve({ output: '{}', stopReason: 'completed' }), dispose: async () => {} }),
    },
    agents: { get: () => undefined },
    sessionQuery: { readSession: async () => ({}) },
    get: (key) => ({ jobs: { start() {} }, timer: { interval() {} } }[key]),
    effect: (fn) => fn(),
    logger: { info(message) { logs.push(String(message)) }, warn(message) { logs.push(String(message)) } },
  }
  return { ctx, tools, guards, logs }
}

function successExecutor() {
  return {
    async run(nodeSpec) {
      return { output: { result: `ok-${nodeSpec?.id}`, notes: 'n' }, sessionId: `fake:${nodeSpec?.id}`, stopReason: 'completed' }
    },
  }
}

function failingExecutor() {
  return {
    async run(nodeSpec) {
      return { output: { wrong: true }, sessionId: `fake-fail:${nodeSpec?.id}`, stopReason: 'completed' }
    },
  }
}

async function makeOrchHarness({ executor, orchestration = {}, storageDir, flowDataDir } = {}) {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-keeper-'))
  const flowStorage = storageDir ?? path.join(workspace, '.dsh-flow')
  const orchStorage = path.join(workspace, 'orch-data')
  const engine = flowCore.createEngine({ executor: executor ?? successExecutor(), config: {} })
  const core = { ...engine, verifyJournal: flowCore.verifyJournal, engineInfo: { kind: 'flow-core' } }
  const logs = []
  const log = (message) => logs.push(String(message))
  const engineResolver = { get: async () => core }
  const flowConfig = { storageDir: flowStorage }
  const shared = createRunSlotContext({ config: flowConfig, log })
  const flowTools = createFlowTools({ engineResolver, config: flowConfig, log, ports: {}, shared })
  const orchConfig = parseOrchestration({
    toolsEnabled: true,
    storageDir: orchStorage,
    ...(flowDataDir ? { flowDataDir } : {}),
    ...orchestration,
  })
  const service = {
    config: orchConfig,
    flowConfig,
    guardState: { hits: [], logErrors: 0, installed: false, installedAt: null },
    engineResolver,
    log,
  }
  const keeperTools = createKeeperTools(service)
  const tools = new Map([...flowTools, ...keeperTools].map((definition) => [definition.name, definition]))
  const exec = { agent: { session: { id: 'ses-orch-keeper' } }, cwd: workspace, signal: new AbortController().signal }
  const call = (name) => (args) => {
    const definition = tools.get(name)
    assert.ok(definition !== undefined, `工具未注册：${name}`)
    return definition.execute(args, exec)
  }
  return {
    workspace,
    flowStorage,
    orchStorage,
    playbookDir: orchConfig.playbookDir,
    guardLogPath: orchConfig.guardLogPath,
    composedDir: orchConfig.composedDir,
    service,
    tools,
    logs,
    exec,
    call,
    run: call('flow_run'),
    status: call('flow_status'),
    list: call('flow_list'),
    compose: call('keeper_compose'),
    learn: call('keeper_learn'),
    guard: call('keeper_guard'),
  }
}

async function cleanup(...harnesses) {
  for (const harness of harnesses) {
    if (harness?.workspace) await rm(harness.workspace, { recursive: true, force: true })
  }
}

// ===================== C1 配置门控 =====================

test('[C1] 工具面计数：缺省 5；dagToolsEnabled → 8；orchestration.toolsEnabled → 8（含 keeper 三件套）；两者同开 → 11', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c1-'))
  try {
    const base = makeCtx()
    apply(base.ctx, { storageDir: workspace, engine: 'auto' })
    assert.deepEqual([...base.tools.keys()].sort(), FLOW_TOOL_NAMES, '缺省只注册 flow 五件套')
    assert.deepEqual([...base.tools.keys()].filter((name) => name.startsWith('keeper_')), [], '缺省不注册 keeper_*')

    const dag = makeCtx()
    apply(dag.ctx, { storageDir: workspace, engine: 'auto', dagToolsEnabled: true })
    assert.deepEqual([...dag.tools.keys()].sort(), [...FLOW_TOOL_NAMES, ...DAG_TOOL_NAMES].sort(), 'dagToolsEnabled=true → 5 + 4')
    assert.deepEqual([...dag.tools.keys()].filter((name) => name.startsWith('keeper_')), [], 'dag 开关不注册 keeper_*')

    const orch = makeCtx()
    apply(orch.ctx, { storageDir: workspace, engine: 'auto', orchestration: { toolsEnabled: true } })
    assert.deepEqual(
      [...orch.tools.keys()].sort(),
      [...FLOW_TOOL_NAMES, ...KEEPER_TOOL_NAMES].sort(),
      'orchestration.toolsEnabled=true → 5 + 3 keeper',
    )

    const both = makeCtx()
    apply(both.ctx, { storageDir: workspace, engine: 'auto', dagToolsEnabled: true, orchestration: { toolsEnabled: true } })
    assert.deepEqual(
      [...both.tools.keys()].sort(),
      [...FLOW_TOOL_NAMES, ...DAG_TOOL_NAMES, ...KEEPER_TOOL_NAMES].sort(),
      '两者同开 → 5 + 4 dag + 3 keeper = 12',
    )
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[C1] 非法 orchestration 配置 → E_CONFIG_INVALID（toolsEnabled 非布尔 / maxNodes 越界 / guard.mode 非法 / 非法正则 / rule id 非法）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c1-bad-'))
  try {
    const badConfigs = [
      { toolsEnabled: 'yes' },
      { maxNodes: 0 },
      { maxNodes: 65 },
      { maxRunMs: 999 },
      { nodeTimeoutMs: 1_200_001 },
      { guard: { mode: 'block' } },
      { guard: { enabled: true, rules: [{ argsRegex: '[' }] } },
      { guard: { enabled: true, rules: [{ id: 'bad id!', argsRegex: 'x' }] } },
      { guard: { enabled: true, rules: [{ tools: [], argsRegex: 'x' }] } },
    ]
    for (const bad of badConfigs) {
      assert.throws(
        () => apply(makeCtx().ctx, { storageDir: workspace, engine: 'auto', orchestration: bad }),
        (error) => String(error.message).includes('E_CONFIG_INVALID'),
        `应拒：${JSON.stringify(bad)}`,
      )
    }
    assert.throws(
      () => apply(makeCtx().ctx, { storageDir: workspace, engine: 'auto', orchestration: 'on' }),
      (error) => String(error.message).includes('E_CONFIG_INVALID') && String(error.message).includes('orchestration'),
    )
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[C1] guard.enabled 且规则非空：宿主无 ctx.tools.guard → E_FLOW_CONFIG fail-closed（零工具注册）；安装抛错同样 fail-closed', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c1-guard-'))
  try {
    const rules = [{ id: 'deny-rm', tools: ['flow_send'], argsRegex: 'rm -rf', reason: 'no rm' }]
    const noGuard = makeCtx({ withGuard: false })
    assert.throws(
      () => apply(noGuard.ctx, { storageDir: workspace, engine: 'auto', orchestration: { toolsEnabled: true, guard: { enabled: true, rules } } }),
      (error) => String(error.message).includes('E_FLOW_CONFIG'),
      '宿主无 guard → E_FLOW_CONFIG',
    )
    assert.equal(noGuard.tools.size, 0, 'fail-closed 前零工具注册（无半残）')

    const throwing = makeCtx({ guardThrows: true })
    assert.throws(
      () => apply(throwing.ctx, { storageDir: workspace, engine: 'auto', orchestration: { guard: { enabled: true, rules } } }),
      (error) => String(error.message).includes('E_FLOW_CONFIG'),
      'guard 安装抛错 → E_FLOW_CONFIG',
    )
    assert.equal(throwing.tools.size, 0, '安装失败零工具注册')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[C1] guard.enabled=true 但 rules 为空 → 不注册 guard、不报错；enabled=false 有规则 → 同样不注册', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c1-empty-'))
  try {
    const empty = makeCtx({ withGuard: false })
    apply(empty.ctx, { storageDir: workspace, engine: 'auto', orchestration: { guard: { enabled: true, rules: [] } } })
    assert.equal(empty.tools.size, 5, '空规则不触发 fail-closed，仍 5 工具')

    const disabled = makeCtx()
    apply(disabled.ctx, { storageDir: workspace, engine: 'auto', orchestration: { guard: { enabled: false, rules: [{ argsRegex: 'x' }] } } })
    assert.equal(disabled.guards.length, 0, 'enabled=false 不注册 guard')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

test('[C4] guard 独立于 toolsEnabled：toolsEnabled=false 仍注册 guard；与 dag guard 并存（guards=2）', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c1-coexist-'))
  try {
    const rules = [{ id: 'deny-rm', tools: ['*'], argsRegex: 'rm -rf', reason: 'no rm' }]
    const onlyGuard = makeCtx()
    apply(onlyGuard.ctx, { storageDir: workspace, engine: 'auto', orchestration: { guard: { enabled: true, mode: 'dry-run', rules } } })
    assert.equal(onlyGuard.guards.length, 1, 'guard 独立于 toolsEnabled 注册')
    assert.equal(onlyGuard.tools.size, 5, '未开 toolsEnabled → 仍 5 工具（无 keeper_guard）')
    assert.equal(onlyGuard.tools.has('keeper_guard'), false)

    const coexist = makeCtx()
    apply(coexist.ctx, {
      storageDir: workspace,
      engine: 'auto',
      dagToolsEnabled: true,
      orchestration: { guard: { enabled: true, mode: 'dry-run', rules } },
    })
    assert.equal(coexist.guards.length, 2, 'dag guard + orchestration guard 并存（宿主多 guard 叠加）')
    assert.equal(coexist.tools.size, 9, '只开 dag 开关：5 + 4 dag')
    // dag guard（先注册）对无归属调用 passthrough；orch guard（后注册）命中规则
    const passThrough = coexist.guards[0]({ name: 'flow_send', arguments: { message: 'rm -rf x' } })
    assert.equal(passThrough, undefined, 'dag guard 对非本树调用 passthrough')
    const hit = coexist.guards[1]({ name: 'flow_send', arguments: { message: 'rm -rf x' }, agent: { id: 'a1' } })
    assert.equal(hit, undefined, 'dry-run 放行')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== C2 compose =====================

test('[C2] 三种 pattern：现代 DSL 经 flow-core compile 通过；拓扑/limits 与 keeper 语义一致；runPrompt 可读', async () => {
  const harness = await makeOrchHarness()
  try {
    const expected = {
      'three-step': {
        nodeIds: ['start', 'plan', 'execute', 'verify', 'end'],
        edges: [['start', 'plan'], ['plan', 'execute'], ['execute', 'verify'], ['verify', 'end']],
      },
      critic: {
        nodeIds: ['start', 'draft', 'critic', 'revise', 'end'],
        edges: [['start', 'draft'], ['draft', 'critic'], ['critic', 'revise'], ['revise', 'end']],
      },
      fanout: {
        nodeIds: ['start', 'plan', 'lane1', 'lane2', 'lane3', 'merge', 'end'],
        edges: [
          ['start', 'plan'], ['plan', 'merge'],
          ['plan', 'lane1'], ['lane1', 'merge'],
          ['plan', 'lane2'], ['lane2', 'merge'],
          ['plan', 'lane3'], ['lane3', 'merge'],
          ['merge', 'end'],
        ],
      },
    }
    for (const [pattern, spec] of Object.entries(expected)) {
      const result = await harness.compose({ objective: `目标-${pattern}`, pattern })
      assert.equal(result.ok, true, `${pattern} 应成功：${result.message ?? ''}`)
      assert.equal(result.mode, 'pattern')
      assert.equal(result.pattern, pattern)
      assert.deepEqual(result.flow.nodes.map((node) => node.id), spec.nodeIds, `${pattern} 节点集/顺序`)
      assert.deepEqual(result.flow.edges.map((edge) => [edge.from, edge.to]), spec.edges, `${pattern} 边`)
      assert.equal(result.flow.limits.maxNodes, 12)
      assert.equal(result.flow.limits.maxRunMs, 600_000)
      assert.equal(result.flow.limits.nodeTimeoutMs, 180_000)
      assert.equal(result.flow.nodes.find((node) => node.id === 'start').type, 'start')
      assert.equal(result.flow.nodes.find((node) => node.id === 'end').type, 'end')
      const firstId = pattern === 'critic' ? 'draft' : 'plan'
      assert.equal(result.flow.nodes.find((node) => node.id === firstId).type, 'session')
      assert.ok(result.flow.nodes.find((node) => node.id === firstId).config.prompt.includes('{{vars.objective}}'))
      const compiled = flowCore.compile(result.flow, { engineFace: 'flow' })
      assert.equal(compiled.ok, true, `${pattern} 产物必须通过 flow-core compile：${JSON.stringify(compiled.violations)}`)
      assert.ok(result.runPrompt.includes('flow_run({'), 'runPrompt 含 flow_run 调用形态')
      assert.ok(result.runPrompt.includes('保留本工具返回的 `flow` 对象原样'), 'runPrompt 警示不得改写 flow')
      assert.ok(result.runPrompt.includes('objective: '), 'runPrompt 绑定 vars')
      assert.ok(result.runPrompt.includes('不要用 subagent 手工复刻本流程'), 'runPrompt 含硬约束行')
      const firstStep = pattern === 'critic' ? '1. draft — 起草' : pattern === 'fanout' ? '1. plan — 拆解' : '1. plan — 方案'
      assert.ok(result.runPrompt.includes(firstStep), `${pattern} runPrompt 拓扑序首步`)
      assert.ok(fs.existsSync(result.composedPath), '审计副本已落 composedDir')
      const copy = JSON.parse(fs.readFileSync(result.composedPath, 'utf8'))
      assert.deepEqual(copy, result.flow, '审计副本与返回 flow 一致')
      assert.equal(path.dirname(result.composedPath), harness.composedDir)
    }

    // fanout angles 2 / 4 拓扑
    const two = await harness.compose({ objective: '二路', pattern: 'fanout', angles: 2 })
    assert.equal(two.ok, true)
    assert.deepEqual(two.flow.nodes.map((node) => node.id), ['start', 'plan', 'lane1', 'lane2', 'merge', 'end'])
    assert.equal(two.flow.nodes.find((node) => node.id === 'merge').config.prompt.includes('分支2'), true)
    assert.equal(two.flow.nodes.find((node) => node.id === 'merge').config.prompt.includes('分支3'), false)
    const four = await harness.compose({ objective: '四路', pattern: 'fanout', angles: 4 })
    assert.equal(four.ok, true)
    assert.equal(four.flow.nodes.filter((node) => node.id.startsWith('lane')).length, 4)
  } finally {
    await cleanup(harness)
  }
})

test('[C2] 负例：坏 angles（1/5/2.5/"3"/null）→ E_INPUT；非 fanout 忽略 angles；坏 vars / pattern / custom / objective', async () => {
  const harness = await makeOrchHarness()
  try {
    for (const angles of [1, 5, 2.5, '3', null]) {
      const result = await harness.compose({ objective: 'x', pattern: 'fanout', angles })
      assert.equal(result.ok, false, `angles=${JSON.stringify(angles)} 应拒绝`)
      assert.equal(result.code, 'E_INPUT')
      assert.equal(result.flow, undefined, '失败不得返回 flow')
      assert.equal(result.runPrompt, undefined, '失败不得返回 runPrompt')
    }
    // angles 缺省 = 3
    const defaulted = await harness.compose({ objective: 'x', pattern: 'fanout' })
    assert.equal(defaulted.ok, true)
    assert.equal(defaulted.flow.nodes.filter((node) => node.id.startsWith('lane')).length, 3)
    // 非 fanout 忽略 angles（旧 keeper 语义：不消费）
    const ignored = await harness.compose({ objective: 'x', pattern: 'three-step', angles: 5 })
    assert.equal(ignored.ok, true, '非 fanout 不消费 angles（忽略）')

    const emptyObjective = await harness.compose({ objective: '   ', pattern: 'three-step' })
    assert.equal(emptyObjective.code, 'E_INPUT')
    const badPattern = await harness.compose({ objective: 'x', pattern: 'nope' })
    assert.equal(badPattern.code, 'E_INPUT')
    const unknownVar = await harness.compose({ objective: 'x', pattern: 'three-step', vars: { nope: '1' } })
    assert.equal(unknownVar.code, 'E_INPUT')
    assert.ok(unknownVar.message.includes('vars.nope'))
    const declaredVar = await harness.compose({ objective: 'x', pattern: 'fanout', vars: { angles: '2' } })
    assert.equal(declaredVar.ok, true, 'fanout 声明的 angles 变量可传')

    const customOk = await harness.compose({
      objective: 'x',
      pattern: 'custom',
      nodes: [
        { id: 'a', label: '甲', prompt: 'do a' },
        { id: 'b', label: '乙', prompt: 'do b' },
      ],
      edges: [{ from: 'a', to: 'b' }],
    })
    assert.equal(customOk.ok, true)
    assert.deepEqual(customOk.flow.nodes.map((node) => node.id), ['start', 'a', 'b', 'end'])
    assert.deepEqual(customOk.flow.edges.map((edge) => [edge.from, edge.to]), [['start', 'a'], ['a', 'b'], ['b', 'end']])
    assert.equal(flowCore.compile(customOk.flow, { engineFace: 'flow' }).ok, true)

    const missingNodes = await harness.compose({ objective: 'x', pattern: 'custom', edges: [] })
    assert.equal(missingNodes.code, 'E_INPUT')
    const missingEdges = await harness.compose({ objective: 'x', pattern: 'custom', nodes: [{ prompt: 'p' }] })
    assert.equal(missingEdges.code, 'E_INPUT')
    const emptyPrompt = await harness.compose({ objective: 'x', pattern: 'custom', nodes: [{ prompt: '  ' }], edges: [] })
    assert.equal(emptyPrompt.code, 'E_INPUT')

    // 失败结果不含 flow / runPrompt（fail-closed 不留半成品）
    for (const failedResult of [emptyObjective, badPattern, unknownVar, missingNodes, missingEdges, emptyPrompt]) {
      assert.equal(failedResult.flow, undefined)
      assert.equal(failedResult.runPrompt, undefined)
    }
  } finally {
    await cleanup(harness)
  }
})

test('[C2] playbook 模式：旧 fixture 可复用、runPrompt 可读；playbook 分支失败不返回 flow/runPrompt', async () => {
  const harness = await makeOrchHarness()
  try {
    fs.mkdirSync(harness.playbookDir, { recursive: true })
    fs.copyFileSync(OLD_FIXTURE, path.join(harness.playbookDir, 'run-r-20261205032133-bxxy.json'))

    const viaColon = await harness.compose({ objective: '复用旧流程', pattern: 'playbook:run-r-20261205032133-bxxy' })
    assert.equal(viaColon.ok, true, `旧 fixture 应可 compose：${viaColon.message ?? ''}`)
    assert.equal(viaColon.mode, 'playbook')
    assert.equal(viaColon.playbookId, 'run-r-20261205032133-bxxy')
    assert.equal(viaColon.flowId, 'three-step.three-step-objective')
    assert.equal(viaColon.flow.dslVersion, '0.1', '旧 playbook flow 原样复用不重写')
    assert.equal(flowCore.compile(viaColon.flow, { engineFace: 'flow' }).ok, true)
    assert.ok(viaColon.runPrompt.includes('flow_run({'))

    const viaPattern = await harness.compose({ objective: '复用旧流程', pattern: 'playbook', playbook: 'run-r-20261205032133-bxxy' })
    assert.equal(viaPattern.ok, true)
    assert.equal(viaPattern.playbookId, 'run-r-20261205032133-bxxy')

    const missing = await harness.compose({ objective: 'x', pattern: 'playbook:nope' })
    assert.equal(missing.ok, false)
    assert.equal(missing.code, 'E_PLAYBOOK_NOT_FOUND')
    assert.equal(missing.flow, undefined)
    assert.equal(missing.runPrompt, undefined)

    const badId = await harness.compose({ objective: 'x', pattern: 'playbook:../escape' })
    assert.equal(badId.ok, false)
    assert.equal(badId.code, 'E_PLAYBOOK_ID')
  } finally {
    await cleanup(harness)
  }
})

// ===================== C3 playbook =====================

test('[C3] 从真实 flow run journal 固化：save/get/list；复用 compose；source 记录 flowHash', async () => {
  const harness = await makeOrchHarness()
  try {
    const composed = await harness.compose({ objective: '固化测试目标', pattern: 'three-step' })
    assert.equal(composed.ok, true)
    const run = await harness.run({ flow: composed.flow, vars: composed.vars, runId: 'R-ORCH-OK' })
    assert.equal(run.status, 'succeeded', `run 应成功：${JSON.stringify(run).slice(0, 400)}`)

    const saved = await harness.learn({ op: 'save', runId: 'R-ORCH-OK', name: '固化演示', notes: 'T-U36 测试' })
    assert.equal(saved.ok, true, `save 应成功：${saved.message ?? ''}`)
    assert.equal(saved.id, 'run-r-orch-ok')
    assert.equal(saved.status, 'succeeded')
    assert.equal(saved.nodeCount, 5)
    assert.ok(fs.existsSync(saved.path), 'playbook 文件已写入')
    assert.equal(path.dirname(saved.path), harness.playbookDir)

    const record = JSON.parse(fs.readFileSync(saved.path, 'utf8'))
    assert.equal(record.schema, 'orch-keeper/playbook/v1')
    assert.equal(record.flowId, composed.flowId)
    assert.equal(record.source.runId, 'R-ORCH-OK')
    assert.equal(record.source.status, 'succeeded')
    assert.ok(typeof record.source.flowHash === 'string' && record.source.flowHash.startsWith('sha256:'), 'source.flowHash 为真 hash')
    assert.deepEqual(record.flow, composed.flow, 'playbook 保存 journal 里的 DSL 原文')

    const got = await harness.learn({ op: 'get', id: 'run-r-orch-ok' })
    assert.equal(got.ok, true)
    assert.equal(got.name, '固化演示')
    assert.equal(got.notes, 'T-U36 测试')
    assert.deepEqual(got.flow, composed.flow)

    const listed = await harness.learn({ op: 'list' })
    assert.equal(listed.ok, true)
    assert.deepEqual(listed.invalid, [])
    assert.equal(listed.playbooks.length, 1)
    assert.equal(listed.playbooks[0].id, 'run-r-orch-ok')

    const reused = await harness.compose({ objective: '再跑一次', pattern: 'playbook:run-r-orch-ok' })
    assert.equal(reused.ok, true, `固化后可复用：${reused.message ?? ''}`)
    assert.equal(reused.mode, 'playbook')
    assert.equal(reused.playbookId, 'run-r-orch-ok')

    // 覆盖保护
    const duplicate = await harness.learn({ op: 'save', runId: 'R-ORCH-OK' })
    assert.equal(duplicate.ok, false)
    assert.equal(duplicate.code, 'E_PLAYBOOK_EXISTS')
    const overwritten = await harness.learn({ op: 'save', runId: 'R-ORCH-OK', overwrite: true, name: '覆盖后' })
    assert.equal(overwritten.ok, true)
    assert.equal((await harness.learn({ op: 'get', id: 'run-r-orch-ok' })).name, '覆盖后')

    // 无选择器：缺省取最新 run
    const latest = await harness.learn({ op: 'save', id: 'latest-run' })
    assert.equal(latest.ok, true, `缺省取最新 journal：${latest.message ?? ''}`)
    assert.equal(latest.runId, 'R-ORCH-OK')
  } finally {
    await cleanup(harness)
  }
})

test('[C3] 非 succeeded 拒绝（E_RUN_NOT_SUCCEEDED）且 force:true 可强制；journal 篡改 → verifyJournal 拒绝；缺 journal → E_RUN_NOT_FOUND', async () => {
  const harness = await makeOrchHarness({ executor: failingExecutor() })
  try {
    const composed = await harness.compose({ objective: '失败目标', pattern: 'three-step' })
    assert.equal(composed.ok, true)
    const run = await harness.run({ flow: composed.flow, vars: composed.vars, runId: 'R-ORCH-FAIL' })
    assert.notEqual(run.status, 'succeeded', '受控失败夹具应使 run 非 succeeded')

    const rejected = await harness.learn({ op: 'save', runId: 'R-ORCH-FAIL' })
    assert.equal(rejected.ok, false)
    assert.equal(rejected.code, 'E_RUN_NOT_SUCCEEDED')
    assert.equal(rejected.runId, 'R-ORCH-FAIL')
    const forced = await harness.learn({ op: 'save', runId: 'R-ORCH-FAIL', force: true, id: 'forced-fail' })
    assert.equal(forced.ok, true, `force 应允许：${forced.message ?? ''}`)
    assert.equal(forced.status, rejected.status)

    const missing = await harness.learn({ op: 'save', runId: 'R-NO-SUCH-RUN' })
    assert.equal(missing.ok, false)
    assert.equal(missing.code, 'E_RUN_NOT_FOUND')
    const missingPath = await harness.learn({ op: 'save', journalPath: path.join(harness.workspace, 'nope.jsonl') })
    assert.equal(missingPath.code, 'E_RUN_NOT_FOUND')
  } finally {
    await cleanup(harness)
  }

  const okHarness = await makeOrchHarness()
  try {
    const composed = await okHarness.compose({ objective: '篡改目标', pattern: 'three-step' })
    await okHarness.run({ flow: composed.flow, vars: composed.vars, runId: 'R-ORCH-TAMPER' })
    const journalFile = path.join(okHarness.flowStorage, 'runs', 'R-ORCH-TAMPER.jsonl')
    const raw = await readFile(journalFile, 'utf8')
    const tampered = raw.replace('"status":"succeeded"', '"status":"failed"')
    assert.notEqual(tampered, raw, '夹具必须确实改到 run/ended.payload.status')
    const tamperedPath = path.join(okHarness.workspace, 'tampered.jsonl')
    await writeFile(tamperedPath, tampered, 'utf8')

    const rejected = await okHarness.learn({ op: 'save', journalPath: tamperedPath, id: 'tampered' })
    assert.equal(rejected.ok, false)
    assert.equal(rejected.code, 'E_JOURNAL_CORRUPTED', `篡改 journal 必须被 verifyJournal 拒：${JSON.stringify(rejected).slice(0, 200)}`)
    assert.equal(fs.existsSync(path.join(okHarness.playbookDir, 'tampered.json')), false, '拒绝时不得写 playbook')

    const brokenJsonPath = path.join(okHarness.workspace, 'broken.jsonl')
    await writeFile(brokenJsonPath, '{"event":"run/created"}\n{not json}\n', 'utf8')
    const broken = await okHarness.learn({ op: 'save', journalPath: brokenJsonPath, id: 'broken' })
    assert.equal(broken.ok, false)
    assert.equal(broken.code, 'E_JOURNAL_CORRUPTED')
  } finally {
    await cleanup(okHarness)
  }
})

test('[C3] playbook 路径穿越 / 非法 id；坏文件显式列出；非 flow 模板不崩；旧 fixture get 成功', async () => {
  const harness = await makeOrchHarness()
  try {
    // 旧 fixture 只读复用
    fs.mkdirSync(harness.playbookDir, { recursive: true })
    fs.copyFileSync(OLD_FIXTURE, path.join(harness.playbookDir, 'run-r-20261205032133-bxxy.json'))
    const old = await harness.learn({ op: 'get', id: 'run-r-20261205032133-bxxy' })
    assert.equal(old.ok, true)
    assert.equal(old.pattern, 'three-step')

    for (const badId of ['../escape', 'a/b', 'x'.repeat(65), 'bad id!']) {
      const saved = await harness.learn({ op: 'save', journalPath: path.join(harness.workspace, 'irrelevant.jsonl'), id: badId })
      assert.equal(saved.ok, false, `非法 id 应拒：${badId}`)
      assert.equal(saved.code, 'E_PLAYBOOK_ID')
    }
    for (const badId of ['../escape', 'a/b', '', 'x'.repeat(65), 'bad id!']) {
      const got = await harness.learn({ op: 'get', id: badId })
      assert.equal(got.ok, false)
      assert.equal(got.code, 'E_PLAYBOOK_ID')
    }
    assert.equal(fs.existsSync(path.join(harness.workspace, 'escape.json')), false, '穿越目标不得被写到 playbookDir 外')

    // 坏 JSON / 非对象
    await writeFile(path.join(harness.playbookDir, 'bad-json.json'), '{not json', 'utf8')
    await writeFile(path.join(harness.playbookDir, 'non-object.json'), '[]', 'utf8')
    // 非 flow 模板（kind 标记）读取容错，compose 拒绝
    await writeFile(
      path.join(harness.playbookDir, 'subplan-tpl.json'),
      JSON.stringify({ schema: 'orch-keeper/playbook/v1', id: 'subplan-tpl', kind: 'subplan', name: '子计划模板', flow: null }),
      'utf8',
    )
    const listed = await harness.learn({ op: 'list' })
    assert.equal(listed.ok, true)
    assert.ok(listed.invalid.some((entry) => entry.file.includes('bad-json.json')))
    assert.ok(listed.invalid.some((entry) => entry.file.includes('non-object.json')))
    assert.ok(listed.playbooks.some((entry) => entry.id === 'subplan-tpl' && entry.kind === 'subplan'))

    const gotBad = await harness.learn({ op: 'get', id: 'bad-json' })
    assert.equal(gotBad.ok, false)
    assert.equal(gotBad.code, 'E_PLAYBOOK_INVALID')

    const composed = await harness.compose({ objective: 'x', pattern: 'playbook:subplan-tpl' })
    assert.equal(composed.ok, false)
    assert.equal(composed.code, 'E_PLAYBOOK_INVALID')
    assert.equal(composed.flow, undefined)

    // flow 模板但 DSL 未通过 compile（config 未知键）→ compose 拒 E_PLAYBOOK_INVALID（compile 门禁咬人）
    await writeFile(
      path.join(harness.playbookDir, 'badflow.json'),
      JSON.stringify({
        schema: 'orch-keeper/playbook/v1',
        id: 'badflow',
        name: '坏 flow',
        flow: {
          id: 'badflow',
          variables: {},
          nodes: [
            { id: 'start', type: 'start', title: 'start' },
            { id: 'x', type: 'session', title: 'x', config: { prompt: 'p', bogusKey: 1 } },
            { id: 'end', type: 'end', title: 'end' },
          ],
          edges: [
            { from: 'start', to: 'x' },
            { from: 'x', to: 'end' },
          ],
        },
      }),
      'utf8',
    )
    const badFlow = await harness.compose({ objective: 'x', pattern: 'playbook:badflow' })
    assert.equal(badFlow.ok, false)
    assert.equal(badFlow.code, 'E_PLAYBOOK_INVALID', `坏 DSL 的 playbook 必须被 compile 拒：${JSON.stringify(badFlow).slice(0, 200)}`)
    assert.ok(Array.isArray(badFlow.violations) && badFlow.violations.length > 0)
    assert.equal(badFlow.flow, undefined)
    assert.equal(badFlow.runPrompt, undefined)
    // get 不 compile（读容错）：坏 flow 也能读出来看
    const gotBadFlow = await harness.learn({ op: 'get', id: 'badflow' })
    assert.equal(gotBadFlow.ok, true)

    const badOp = await harness.learn({ op: 'nope' })
    assert.equal(badOp.ok, false)
    assert.equal(badOp.code, 'E_INPUT')
  } finally {
    await cleanup(harness)
  }
})

// ===================== C4 guard =====================

test('[C4] guard dry-run / enforce 语义与脱敏日志；非匹配不记日志；规则首命中生效', async () => {
  const harness = await makeOrchHarness({
    orchestration: {
      guard: {
        enabled: true,
        mode: 'dry-run',
        rules: [
          { id: 'deny-rm', tools: ['flow_send'], argsRegex: 'rm -rf', reason: 'no rm' },
          { id: 'deny-any', tools: ['*'], argsRegex: 'secret', reason: 'no secret' },
        ],
      },
    },
  })
  try {
    const dryRun = harness.service.config.guard
    assert.equal(dryRun.mode, 'dry-run')
    // 通过 orch guard 函数跑（services 里没有 guard，这里直接用 makeGuard 语义：installGuard 未安装）
    const { makeGuard } = await import('../lib/orch-guard.js')
    const guard = makeGuard(harness.service)
    assert.equal(guard({ name: 'flow_send', arguments: { message: 'rm -rf /tmp' } }), undefined, 'dry-run 放行')
    assert.equal(harness.service.guardState.hits.length, 1)
    const logged = JSON.parse(fs.readFileSync(harness.guardLogPath, 'utf8').trim().split(/\r?\n/)[0])
    assert.equal(logged.rule, 'deny-rm')
    assert.equal(logged.tool, 'flow_send')
    assert.equal(logged.mode, 'dry-run')
    assert.equal(logged.args, JSON.stringify({ message: 'rm -rf /tmp' }))

    // 脱敏：token / password 掩码，深层截断，日志行不落明文
    guard({
      name: 'flow_send',
      arguments: {
        message: 'secret token here',
        token: 'tok-abc',
        nested: { password: 'pw-secret', ok: 1, deeper: { a: { b: { c: { d: 'too-deep' } } } } },
      },
      callId: 'c1',
      rootCallId: 'r1',
      agent: { id: 'a1' },
    })
    assert.equal(harness.service.guardState.hits.length, 2)
    const lines = fs.readFileSync(harness.guardLogPath, 'utf8').trim().split(/\r?\n/).map((line) => JSON.parse(line))
    const second = lines[1]
    const argsSeen = JSON.parse(second.args)
    assert.equal(argsSeen.token, '***', '凭据键掩码')
    assert.equal(argsSeen.nested.password, '***', '嵌套凭据键掩码')
    assert.equal(argsSeen.nested.deeper.a.b.c, '[…]', '超深截断')
    assert.ok(second.args.includes('***') && !second.args.includes('tok-abc'), '日志不含凭据明文')

    // 非匹配：不记日志
    guard({ name: 'flow_send', arguments: { message: 'echo hello' } })
    assert.equal(harness.service.guardState.hits.length, 2, '非匹配不增加命中')
    guard({ name: 'flow_list', arguments: { message: 'hello' } })
    assert.equal(harness.service.guardState.hits.length, 2, '工具名不匹配不增加命中')
  } finally {
    await cleanup(harness)
  }

  const enforceHarness = await makeOrchHarness({
    orchestration: {
      guard: {
        enabled: true,
        mode: 'enforce',
        rules: [{ id: 'deny-rm', tools: ['flow_send'], argsRegex: 'rm -rf', reason: 'no rm' }],
      },
    },
  })
  try {
    const { makeGuard } = await import('../lib/orch-guard.js')
    const guard = makeGuard(enforceHarness.service)
    const denied = guard({ name: 'flow_send', arguments: { message: 'rm -rf /' }, callId: 'c2', agent: { id: 'a1' } })
    assert.deepEqual(denied, {
      reason: '[orch-keeper] deny-rm: no rm',
      info: { rule: 'deny-rm', tool: 'flow_send', mode: 'enforce' },
    })
    const allowed = guard({ name: 'flow_send', arguments: { message: 'echo hi' } })
    assert.equal(allowed, undefined)
  } finally {
    await cleanup(enforceHarness)
  }
})

test('[C4] 超长 args 截断 600 + …；keeper_guard status/log（installed/hits/limit 边界）；日志坏行与写入失败', async () => {
  const workspace = await mkdtemp(path.join(os.tmpdir(), 'ure-orch-c4-'))
  try {
    const orchStorage = path.join(workspace, 'orch')
    const ctxPack = makeCtx()
    apply(ctxPack.ctx, {
      storageDir: workspace,
      engine: 'auto',
      orchestration: {
        toolsEnabled: true,
        storageDir: orchStorage,
        guard: { enabled: true, mode: 'dry-run', rules: [{ id: 'big', tools: ['*'], argsRegex: 'x'.repeat(10), reason: 'big' }] },
      },
    })
    assert.equal(ctxPack.guards.length, 1, 'guard 已注册')
    const guard = ctxPack.guards[0]
    const exec = { agent: { session: { id: 'ses-guard' } }, cwd: workspace, signal: new AbortController().signal }

    // 6 次超长参数命中
    for (let index = 0; index < 6; index += 1) {
      guard({ name: 'flow_send', arguments: { message: `x${'x'.repeat(900)}-${index}` }, agent: { id: 'a1' } })
    }
    const guardTool = ctxPack.tools.get('keeper_guard')
    const status = await guardTool.execute({ op: 'status' }, exec)
    assert.equal(status.ok, true)
    assert.equal(status.installed, true)
    assert.equal(status.hitCount, 6)
    assert.equal(status.mode, 'dry-run')
    assert.equal(status.enabled, true)
    assert.equal(status.rules.length, 1)
    assert.equal(status.hits.length, 6)
    assert.equal(status.guardLogPath, path.join(orchStorage, 'guard.log.jsonl'))

    const logDefault = await guardTool.execute({ op: 'log' }, exec)
    assert.equal(logDefault.ok, true)
    assert.equal(logDefault.total, 6)
    assert.equal(logDefault.entries.length, 6)
    assert.ok(logDefault.entries[0].args.endsWith('…'), '超长参数以 … 结尾')
    assert.equal(logDefault.entries[0].args.length, 601, '600 字符 + 省略号')
    assert.ok(!logDefault.entries[0].args.includes('x'.repeat(601)))

    const logLimit2 = await guardTool.execute({ op: 'log', limit: 2 }, exec)
    assert.equal(logLimit2.entries.length, 2)
    const logLimit0 = await guardTool.execute({ op: 'log', limit: 0 }, exec)
    assert.equal(logLimit0.entries.length, 1, 'limit 0 钳到 1')
    const logLimitHuge = await guardTool.execute({ op: 'log', limit: 999 }, exec)
    assert.equal(logLimitHuge.entries.length, 6, '上界钳到 100（<= 现有条数）')

    // 尾行截断 / 坏行忽略
    fs.appendFileSync(path.join(orchStorage, 'guard.log.jsonl'), '{torn-line\n', 'utf8')
    const afterTorn = await guardTool.execute({ op: 'log' }, exec)
    assert.equal(afterTorn.total, 6, '坏行被忽略')

    // 日志写入失败：guard 仍不抛、只计 logErrors
    const blocked = await makeOrchHarness({
      orchestration: {
        guard: { enabled: true, mode: 'dry-run', rules: [{ id: 'r', tools: ['*'], argsRegex: 'boom', reason: 'x' }] },
      },
    })
    try {
      // 令 guardLogPath 的父路径被文件占位 → append 失败
      fs.mkdirSync(blocked.orchStorage, { recursive: true })
      await writeFile(blocked.guardLogPath, '', 'utf8')
      // 把 guardLogPath 本身变成目录
      fs.rmSync(blocked.guardLogPath, { force: true })
      fs.mkdirSync(blocked.guardLogPath, { recursive: true })
      const { makeGuard } = await import('../lib/orch-guard.js')
      const guard = makeGuard(blocked.service)
      assert.equal(guard({ name: 'flow_send', arguments: { message: 'boom' } }), undefined, '日志失败不打断管线')
      assert.equal(blocked.service.guardState.logErrors, 1)
    } finally {
      await cleanup(blocked)
    }

    // 非法 op
    const badOp = await guardTool.execute({ op: 'nope' }, exec)
    assert.equal(badOp.ok, false)
    assert.equal(badOp.code, 'E_INPUT')
  } finally {
    await rm(workspace, { recursive: true, force: true })
  }
})

// ===================== C5 无回归 =====================

test('[C5] 缺省 orchestration 不改 flow_* 工具集合与行为；开启 orchestration 后 flow_run/flow_status/flow_list 仍正常', async () => {
  const harness = await makeOrchHarness()
  try {
    assert.equal(harness.tools.size, 8, 'flow 5 + keeper 3')
    const legacyFlow = {
      id: 'u36-legacy',
      dslVersion: '0.1',
      nodes: [{ id: 's1', type: 'session', input: { prompt: 'do s1' } }],
      edges: [],
    }
    const run = await harness.run({ flow: legacyFlow, runId: 'R-U36-LEGACY' })
    assert.equal(run.status, 'succeeded', `legacy flow 行为不变：${JSON.stringify(run).slice(0, 300)}`)
    const status = await harness.status({ runId: 'R-U36-LEGACY' })
    assert.equal(status.status, 'succeeded')
    const listed = await harness.list({})
    assert.ok(listed.runs.some((entry) => entry.runId === 'R-U36-LEGACY'), 'flow_list 可见')
  } finally {
    await cleanup(harness)
  }

  // createFlowTools 自身仍是 5 件套（keeper 不污染工厂）
  const defs = createFlowTools({ engineResolver: { get: async () => ({}) }, config: {}, log: () => {}, ports: {} })
  assert.deepEqual(defs.map((entry) => entry.name).sort(), FLOW_TOOL_NAMES)
})
