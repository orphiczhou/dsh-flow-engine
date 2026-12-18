/**
 * T-U36：预编排工具面（原 orch-keeper 的 keeper_compose / keeper_learn / keeper_guard 迁入）。
 *
 * 仅在 `config.orchestration.toolsEnabled === true` 时由装配层注册，缺省注册集合逐字不变。
 * - keeper_compose：确定性组装现代 flow DSL（flow-core compile 校验；失败不返回 flow/runPrompt）。
 * - keeper_learn：从 flow engine 的 run journal 固化/查询 playbook（必须经 verifyJournal 校验 hash 链）。
 * - keeper_guard：查看 guard 状态与命中记录（日志日志落 guardLogPath）。
 *
 * 任一工具的 execute 失败只返回结构化 `{ok:false,code,message,...}`（模型可读），不抛异常。
 *
 * @module lib/orch-tools
 */
import fs from 'node:fs'
import path from 'node:path'
import { resolveStorageRoot, resolveRunTarget } from './storage-path.js'
import { compileWithFlowCore, composeFlow, buildRunPrompt, slug } from './orch-compose.js'
import { listPlaybooks, getPlaybook, savePlaybook, isValidPlaybookId, isFlowPlaybook } from './orch-playbook.js'
import { readGuardLog } from './orch-guard.js'

const RUN_ID_RE = /^[A-Za-z0-9._-]{1,64}$/

function text(value) {
  return [{ type: 'text', text: value }]
}

function fail(code, message, extra = {}) {
  return { ok: false, code, message, ...extra }
}

function stamp() {
  return new Date().toISOString().replace(/[:.]/g, '-')
}

function resolveHostCwd(exec, workingDirectory) {
  const session = exec?.agent?.session
  if (workingDirectory) {
    try {
      if (session !== undefined && typeof workingDirectory.get === 'function') {
        const dir = workingDirectory.get(session)
        if (typeof dir === 'string' && dir.trim() !== '') return { cwd: dir, source: 'workingDirectory' }
      }
      if (typeof workingDirectory.defaultDirectory === 'string' && workingDirectory.defaultDirectory !== '') {
        return { cwd: workingDirectory.defaultDirectory, source: 'workingDirectory' }
      }
    } catch {
      /* 服务形状防御：退回 exec.cwd */
    }
  }
  if (typeof exec?.cwd === 'string' && exec.cwd !== '') return { cwd: exec.cwd, source: 'exec.cwd' }
  return { cwd: null, source: null }
}

function parseJournalText(raw) {
  const events = []
  const malformed = []
  const lines = raw.split(/\r?\n/)
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index].trim()
    if (line === '') continue
    try {
      const parsed = JSON.parse(line)
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed) || typeof parsed.event !== 'string') {
        malformed.push({ line: index + 1, reason: 'entry must be an object with a string event' })
        continue
      }
      events.push(parsed)
    } catch {
      malformed.push({ line: index + 1, reason: 'not valid JSON' })
    }
  }
  return { events, malformed }
}

function summarizeJournal(events) {
  const created = events.find((entry) => entry.event === 'run/created') ?? null
  const ended = [...events].reverse().find((entry) => entry.event === 'run/ended') ?? null
  const payload = created?.payload && typeof created.payload === 'object' ? created.payload : {}
  const first = events[0]
  const last = events[events.length - 1]
  return {
    runId: created?.run ?? first?.run ?? null,
    flowId: payload.flowId ?? null,
    flowHash: payload.flowHash ?? null,
    engineVersion: payload.engineVersion ?? null,
    flow: payload.dsl ?? null,
    inputs: payload.inputs ?? null,
    nodeCount: Array.isArray(payload.nodes) ? payload.nodes.length : null,
    status: ended?.payload?.status ?? (ended === undefined ? 'incomplete' : null),
    outputs: ended?.payload?.outputs ?? null,
    error: ended?.payload?.error ?? null,
    stats: ended?.payload?.stats ?? null,
    createdAt: created?.ts ?? null,
    endedAt: ended?.ts ?? null,
    lastEvent: last?.event ?? null,
    lastSeq: last?.seq ?? null,
    eventCount: events.length,
  }
}

function flowStorageOf(service, exec) {
  const host = resolveHostCwd(exec, service.workingDirectory)
  const resolved = resolveStorageRoot({
    config: service.flowConfig ?? {},
    hostCwd: host.cwd ?? undefined,
    hostCwdSource: host.source ?? undefined,
  })
  if (!resolved?.ok) return { ok: false, error: resolved?.error ?? { code: 'E_CONFIG', message: '无法解析 flow 存储根' } }
  return { ok: true, root: resolved.root, runsDir: path.join(resolved.root, 'runs') }
}

function latestRunInDir(runsDir) {
  let entries
  try {
    entries = fs.readdirSync(runsDir, { withFileTypes: true })
  } catch {
    return null
  }
  let best = null
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith('.jsonl')) continue
    const file = path.join(runsDir, entry.name)
    let mtimeMs = 0
    try {
      mtimeMs = fs.statSync(file).mtimeMs
    } catch {
      continue
    }
    if (best === null || mtimeMs > best.mtimeMs) {
      best = { mtimeMs, runId: entry.name.slice(0, -'.jsonl'.length) }
    }
  }
  return best
}

/** 定位 journal：显式 journalPath → flow-engine 存储根（按 runId / 最新）→ orch flowDataDir 回退。 */
function locateJournal(service, input, exec) {
  const journalPathRaw = typeof input?.journalPath === 'string' ? input.journalPath.trim() : ''
  const runIdRaw = typeof input?.runId === 'string' ? input.runId.trim() : ''
  if (journalPathRaw !== '') return { ok: true, journalPath: path.resolve(journalPathRaw) }

  const storage = flowStorageOf(service, exec)
  const orchDataDir = service.config?.flowDataDir ?? null
  const orchRunsDir = orchDataDir ? path.join(orchDataDir, 'runs') : null

  if (runIdRaw !== '') {
    if (!RUN_ID_RE.test(runIdRaw)) return { ok: false, code: 'E_RUN_NOT_FOUND', message: `runId 非法：${runIdRaw}` }
    if (storage.ok) {
      const targets = resolveRunTarget({ root: storage.root, runId: runIdRaw, create: false })
      if (targets?.ok && targets.journalExists) return { ok: true, journalPath: targets.journalFile }
    }
    if (orchRunsDir) return { ok: true, journalPath: path.join(orchRunsDir, `${runIdRaw}.jsonl`) }
    return { ok: false, code: 'E_RUN_NOT_FOUND', message: `journal 不存在：run ${runIdRaw}` }
  }

  // 无选择器：取最新 run（flow-engine 存储根优先，其次 flowDataDir）。
  const candidates = []
  if (storage.ok) {
    const latest = latestRunInDir(storage.runsDir)
    if (latest) candidates.push({ ...latest, journalPath: path.join(storage.runsDir, `${latest.runId}.jsonl`) })
  }
  if (orchRunsDir) {
    const latest = latestRunInDir(orchRunsDir)
    if (latest) candidates.push({ ...latest, journalPath: path.join(orchRunsDir, `${latest.runId}.jsonl`) })
  }
  if (candidates.length === 0) {
    const where = [...(storage.ok ? [storage.runsDir] : []), ...(orchRunsDir ? [orchRunsDir] : [])].join(', ') || '(无可用存储根)'
    return { ok: false, code: 'E_RUN_NOT_FOUND', message: `没有找到任何 run journal（${where}）` }
  }
  candidates.sort((a, b) => b.mtimeMs - a.mtimeMs)
  return { ok: true, journalPath: candidates[0].journalPath }
}

/** 读 + 校验 + 摘要一个 run journal。任何一步失败 fail-closed。 */
async function loadRunJournal(service, input, exec) {
  const located = locateJournal(service, input, exec)
  if (!located.ok) return located
  const journalPath = located.journalPath
  let raw
  try {
    raw = fs.readFileSync(journalPath, 'utf8')
  } catch (error) {
    if (error?.code === 'ENOENT') return fail('E_RUN_NOT_FOUND', `journal 不存在：${journalPath}`)
    return fail('E_JOURNAL_READ', `journal 读取失败：${journalPath}：${error instanceof Error ? error.message : String(error)}`)
  }
  const { events, malformed } = parseJournalText(raw)
  if (malformed.length > 0) {
    return fail('E_JOURNAL_CORRUPTED', `journal 含有不可解析的行（第 ${malformed[0].line} 行）：${malformed[0].reason}`, { journalPath })
  }
  if (events.length === 0) return fail('E_JOURNAL_INVALID', `journal 为空：${journalPath}`)
  if (typeof events[0].hash !== 'string' || events[0].hash === '') {
    return fail('E_JOURNAL_CORRUPTED', `journal 无 hash 链，无法校验：${journalPath}`, { journalPath })
  }
  let engine = null
  try {
    engine = await service.engineResolver?.get?.()
  } catch (error) {
    return fail('E_FLOW_CONFIG', `无法获取引擎：${error instanceof Error ? error.message : String(error)}`)
  }
  if (typeof engine?.verifyJournal !== 'function') {
    return fail('E_FLOW_CONFIG', '引擎未提供 verifyJournal，无法校验 journal hash 链')
  }
  let verified
  try {
    verified = engine.verifyJournal(events)
  } catch (error) {
    return fail('E_JOURNAL_CORRUPTED', `verifyJournal 抛错：${error instanceof Error ? error.message : String(error)}`, { journalPath })
  }
  if (verified !== null && typeof verified === 'object' && verified.ok === false) {
    const broken = verified.firstBroken
    const reason = broken !== undefined ? `seq=${broken.seq}: ${broken.reason}` : 'hash chain verification failed'
    return fail('E_JOURNAL_CORRUPTED', `journal hash 链校验失败：${reason}`, { journalPath, firstBroken: broken ?? null })
  }
  const summary = summarizeJournal(events)
  if (summary.flow === null || summary.flow === undefined) {
    return fail('E_JOURNAL_NO_FLOW', `journal 中缺少 run/created.payload.dsl（无法恢复流程）：${journalPath}`, { journalPath, runId: summary.runId })
  }
  return { ok: true, summary, journalPath, events }
}

function persistComposed(config, flow, log) {
  try {
    fs.mkdirSync(config.composedDir, { recursive: true })
    const file = path.join(config.composedDir, `${stamp()}-${slug(flow.id, 'flow')}.json`)
    fs.writeFileSync(file, `${JSON.stringify(flow, null, 2)}\n`, 'utf8')
    return file
  } catch (error) {
    log?.(`composed 审计副本写入失败：${error instanceof Error ? error.message : String(error)}`)
    return null
  }
}

function violationList(violations) {
  return (violations ?? []).map((entry) => `- [${entry?.code ?? 'E_DSL_INVALID'}] ${entry?.path ?? ''}: ${entry?.message ?? ''}`)
}

async function fromPlaybook(service, input) {
  const pattern = input.pattern
  const id = pattern === 'playbook' ? input.playbook : String(pattern).slice('playbook:'.length)
  if (!isValidPlaybookId(id)) {
    return fail('E_PLAYBOOK_ID', `playbook id 非法：${String(id)}`)
  }
  const got = getPlaybook(service.config, id)
  if (!got.ok) return fail(got.code, got.message)
  const record = got.record
  if (!isFlowPlaybook(record)) {
    return fail('E_PLAYBOOK_INVALID', `playbook 不是 flow 模板：${id}`)
  }
  const flow = record.flow
  const checked = await compileWithFlowCore(flow)
  if (checked.unavailable) {
    return fail('E_FLOW_CONFIG', checked.violations[0]?.message ?? 'flow-core compile 不可用')
  }
  if (!checked.ok) {
    return fail('E_PLAYBOOK_INVALID', `playbook 内的 flow 未通过校验：${id}`, { violations: checked.violations })
  }
  const declared = flow.variables && typeof flow.variables === 'object'
    ? flow.variables
    : (flow.vars && typeof flow.vars === 'object' ? flow.vars : {})
  const values = { objective: input.objective }
  if (input.vars && typeof input.vars === 'object' && !Array.isArray(input.vars)) {
    for (const [key, value] of Object.entries(input.vars)) {
      if (key === 'objective') continue
      if (!Object.prototype.hasOwnProperty.call(declared, key)) {
        return fail('E_INPUT', `vars.${key} 未在 playbook 中声明`)
      }
      values[key] = typeof value === 'string' ? value : JSON.stringify(value)
    }
  }
  return {
    ok: true,
    flow,
    id: flow.id ?? record.flowId,
    vars: values,
    playbookId: id,
    runPrompt: buildRunPrompt(flow, values),
  }
}

function composeTool(service) {
  return {
    name: 'keeper_compose',
    description:
      '把编排意图确定性地组装成可被 flow_run 执行的流程（pattern：three-step 方案→执行→校验 / critic 起草→评审→定稿 / fanout 拆解→N 路并行→汇总 / custom 自定义；或 pattern="playbook:<id>" 复用已固化流程）。只做校验与组装，不执行任何流程。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        objective: { type: 'string', description: '一句话目标，绑定到 {{vars.objective}}' },
        pattern: {
          type: 'string',
          description: 'three-step | critic | fanout | custom | playbook | playbook:<id>',
        },
        playbook: { type: 'string', description: 'pattern=playbook 时要复用的 playbook id' },
        name: { type: 'string', description: '流程显示名（缺省由 objective 派生）' },
        angles: { type: 'integer', description: 'fanout 并行路数（2..4，缺省 3）' },
        vars: { type: 'object', description: '运行变量 {key: string}，objective 自动绑定' },
        nodes: {
          type: 'array',
          description: 'pattern=custom 时的节点数组',
          items: {
            type: 'object',
            properties: {
              id: { type: 'string' },
              label: { type: 'string' },
              prompt: { type: 'string' },
            },
            required: ['prompt'],
          },
        },
        edges: {
          type: 'array',
          description: 'pattern=custom 时的边数组',
          items: {
            type: 'object',
            properties: {
              from: { type: 'string' },
              to: { type: 'string' },
            },
            required: ['from', 'to'],
          },
        },
      },
      required: ['objective', 'pattern'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => {
        if (!value || typeof value !== 'object') return text('keeper_compose 失败：E_UNKNOWN')
        if (value.ok !== true) {
          const lines = [`keeper_compose 失败：${value.code ?? 'E_UNKNOWN'}`]
          if (value.message) lines.push(String(value.message))
          lines.push(...violationList(value.violations))
          return text(lines.join('\n'))
        }
        const flow = value.flow ?? {}
        const lines = [
          `已生成流程：${value.flowId}（${value.mode === 'playbook'
            ? `复用 playbook ${value.playbookId}`
            : `pattern ${value.pattern ?? 'pattern'}`}）`,
          `节点数：${Array.isArray(flow.nodes) ? flow.nodes.length : 0} · 变量：${Object.keys(value.vars ?? {}).join(', ')}`,
          '',
          'flow（原样传给 flow_run 的 flow 参数）：',
          JSON.stringify(flow, null, 2),
          '',
          '执行提示：',
          String(value.runPrompt ?? ''),
        ]
        if (value.composedPath) lines.push('', `审计副本：${value.composedPath}`)
        return text(lines.join('\n'))
      },
    },
    execute: async (args, exec) => {
      const input = args ?? {}
      if (typeof input.objective !== 'string' || input.objective.trim() === '') {
        return fail('E_INPUT', 'objective 必须是非空字符串')
      }
      if (typeof input.pattern !== 'string' || input.pattern.trim() === '') {
        return fail('E_INPUT', 'pattern 必须是非空字符串')
      }
      const pattern = input.pattern
      if (pattern === 'playbook' || pattern.startsWith('playbook:')) {
        const from = await fromPlaybook(service, input)
        if (!from.ok) return from
        return {
          ok: true,
          mode: 'playbook',
          pattern,
          flowId: from.id,
          playbookId: from.playbookId,
          vars: from.vars,
          flow: from.flow,
          runPrompt: from.runPrompt,
        }
      }
      const composed = composeFlow(service, input)
      if (!composed.ok) return fail(composed.code ?? 'E_INPUT', composed.message)
      const checked = await compileWithFlowCore(composed.flow)
      if (checked.unavailable) {
        return fail('E_FLOW_CONFIG', checked.violations[0]?.message ?? 'flow-core compile 不可用')
      }
      if (!checked.ok) {
        return fail('E_FLOW_INVALID', `组装出的流程未通过确定性校验（${checked.violations.length} 项）`, {
          violations: checked.violations,
        })
      }
      const composedPath = persistComposed(service.config, composed.flow, service.log)
      return {
        ok: true,
        mode: 'pattern',
        pattern,
        flowId: composed.id,
        playbookId: composed.playbookId,
        vars: composed.vars,
        flow: composed.flow,
        runPrompt: composed.runPrompt,
        composedPath,
      }
    },
  }
}

function learnTool(service) {
  return {
    name: 'keeper_learn',
    description:
      '固化/查询可复用流程（playbook）。save 从 flow engine 的 run journal 里提取实际跑过的 DSL（默认只接受 succeeded，force 可破）；list/get 查看已固化流程。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        op: { type: 'string', enum: ['save', 'list', 'get'], description: 'save | list | get' },
        runId: { type: 'string', description: 'save：要固化的 run id（缺省取最新 journal）' },
        journalPath: { type: 'string', description: 'save：直接指定 journal 路径（优先于 runId）' },
        id: { type: 'string', description: 'save/get：playbook id（save 缺省由 runId 派生）' },
        name: { type: 'string', description: 'save：显示名' },
        notes: { type: 'string', description: 'save：备注（适用范围/注意事项）' },
        force: { type: 'boolean', description: 'save：允许固化非 succeeded 的 run' },
        overwrite: { type: 'boolean', description: 'save：覆盖同名 playbook' },
      },
      required: ['op'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => {
        if (!value || typeof value !== 'object') return text('keeper_learn 失败：E_UNKNOWN')
        if (value.ok !== true) {
          const lines = [`keeper_learn 失败：${value.code ?? 'E_UNKNOWN'}`]
          if (value.message) lines.push(String(value.message))
          lines.push(...violationList(value.violations))
          return text(lines.join('\n'))
        }
        if (value.op === 'list') {
          const playbooks = Array.isArray(value.playbooks) ? value.playbooks : []
          const invalid = Array.isArray(value.invalid) ? value.invalid : []
          const lines = [`已固化流程 ${playbooks.length} 个（目录 ${service.config.playbookDir}）`]
          if (playbooks.length === 0) lines.push('（还没有 playbook；先跑一个 flow_run，再 keeper_learn save）')
          for (const entry of playbooks) {
            lines.push(`- ${entry.id} · ${entry.name} · ${entry.nodeCount} 节点 · 来源 ${entry.source?.runId ?? '?'} · ${entry.createdAt}`)
          }
          for (const entry of invalid) lines.push(`- ⚠ 无法解析：${entry.file}（${entry.error}）`)
          return text(lines.join('\n'))
        }
        if (value.op === 'get') {
          const lines = [
            `playbook：${value.id} · ${value.name ?? value.id}`,
            `flowId：${value.flowId} · 节点 ${value.nodeCount} · 来源 ${value.source?.runId ?? '?'}（${value.source?.status ?? '?'}）`,
          ]
          if (value.notes) lines.push(String(value.notes))
          lines.push('', JSON.stringify(value.flow, null, 2))
          return text(lines.join('\n'))
        }
        const lines = [
          `已固化：${value.id}`,
          `来源 run：${value.runId}（${value.status}）· flowId ${value.flowId} · ${value.nodeCount} 节点`,
          `文件：${value.path}`,
          '',
          `复用：keeper_compose({ objective: "…", pattern: "playbook:${value.id}" })`,
        ]
        return text(lines.join('\n'))
      },
    },
    execute: async (args, exec) => {
      const input = args ?? {}
      const op = input.op
      if (op === 'list') {
        return { ok: true, op: 'list', ...listPlaybooks(service.config) }
      }
      if (op === 'get') {
        const got = getPlaybook(service.config, input.id)
        if (!got.ok) return fail(got.code, got.message)
        const record = got.record
        const result = {
          ok: true,
          op: 'get',
          id: record.id,
          name: record.name,
          pattern: record.pattern,
          flowId: record.flowId,
          nodeCount: record.nodeCount,
          createdAt: record.createdAt,
          source: record.source ?? null,
          notes: record.notes ?? '',
          flow: record.flow,
        }
        if (record.kind !== undefined) result.kind = record.kind
        if (record.schema !== undefined) result.schema = record.schema
        return result
      }
      if (op !== 'save') {
        return fail('E_INPUT', 'op 必须是 save|list|get')
      }
      const overrideId = typeof input.id === 'string' ? input.id.trim() : ''
      if (overrideId !== '' && !isValidPlaybookId(overrideId)) {
        return fail('E_PLAYBOOK_ID', `playbook id 非法：${String(overrideId)}`)
      }
      const loaded = await loadRunJournal(service, input, exec)
      if (!loaded.ok) return loaded
      const { summary, journalPath } = loaded
      if (summary.status !== 'succeeded' && input.force !== true) {
        return fail(
          'E_RUN_NOT_SUCCEEDED',
          `run ${summary.runId} 状态为 ${String(summary.status)}，未固化（传 force:true 可强制）`,
          { runId: summary.runId, status: summary.status, error: summary.error ?? null },
        )
      }
      const flow = summary.flow
      const checked = await compileWithFlowCore(flow)
      if (checked.unavailable) {
        return fail('E_FLOW_CONFIG', checked.violations[0]?.message ?? 'flow-core compile 不可用')
      }
      if (!checked.ok) {
        return fail('E_FLOW_INVALID', `journal 中的 DSL 未通过校验（${checked.violations.length} 项）`, {
          violations: checked.violations,
        })
      }
      const id = overrideId !== '' ? overrideId : `run-${slug(summary.runId ?? 'latest', 'run')}`
      const flowId = summary.flowId ?? flow?.id ?? null
      const nodeCount = Array.isArray(flow?.nodes) ? flow.nodes.length : (summary.nodeCount ?? 0)
      const saved = savePlaybook(
        service.config,
        {
          id,
          name: typeof input.name === 'string' && input.name.trim() !== '' ? input.name.trim() : (flow?.name ?? flow?.title ?? id),
          pattern: typeof flow?.id === 'string' ? flow.id.split('.')[0] : 'learned',
          flowId,
          nodeCount,
          source: {
            runId: summary.runId,
            journalPath,
            status: summary.status,
            flowHash: summary.flowHash ?? checked.flowHash ?? null,
            stats: summary.stats ?? null,
          },
          notes: typeof input.notes === 'string' ? input.notes : '',
          flow,
        },
        { overwrite: input.overwrite === true },
      )
      if (!saved.ok) return fail(saved.code, saved.message)
      return {
        ok: true,
        op: 'save',
        id,
        path: saved.path,
        name: saved.record.name,
        flowId,
        nodeCount,
        status: summary.status,
        runId: summary.runId,
      }
    },
  }
}

function guardTool(service) {
  return {
    name: 'keeper_guard',
    description:
      '查看硬约束（工具层 guard）状态与命中记录。guard 在模型决定调用工具之后、工具体执行之前介入：dry-run 只记日志放行，enforce 直接拒绝（模型无法绕过）。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      properties: {
        op: { type: 'string', enum: ['status', 'log'], description: 'status | log' },
        limit: { type: 'integer', description: 'log：返回最近 N 条（1..100，缺省 20）' },
      },
      required: ['op'],
    },
    output: {
      schema: { type: 'object' },
      render: (_args, value) => {
        if (!value || typeof value !== 'object') return text('keeper_guard 失败：E_UNKNOWN')
        if (value.ok !== true) {
          const lines = [`keeper_guard 失败：${value.code ?? 'E_UNKNOWN'}`]
          if (value.message) lines.push(String(value.message))
          return text(lines.join('\n'))
        }
        if (value.op === 'log') {
          const entries = Array.isArray(value.entries) ? value.entries : []
          const lines = [`guard 日志 ${entries.length}/${value.total ?? entries.length} 条（${value.path}）`]
          if (entries.length === 0) lines.push('（没有命中记录）')
          for (const entry of entries) {
            lines.push(`- ${entry.ts} · ${entry.mode} · 规则 ${entry.rule} · ${entry.tool} · agent ${entry.agent ?? '?'} · ${entry.args}`)
          }
          return text(lines.join('\n'))
        }
        const guardConfig = service.config.guard
        const rules = Array.isArray(value.rules) ? value.rules : []
        const lines = [
          `guard：${value.enabled
            ? (value.mode === 'enforce' ? 'enforce（命中即拒绝）' : 'dry-run（只记日志）')
            : '已关闭'}`,
          `安装状态：${value.installed
            ? `installed @ ${value.installedAt}`
            : `NOT INSTALLED${value.error ? `（${value.error}）` : ''}`}`,
          `规则 ${rules.length} 条：`,
          ...rules.map((rule) => `- ${rule.enabled ? '●' : '○'} ${rule.id} · ${(rule.tools ?? []).join(',')} · /${rule.source}/ · ${rule.reason}`),
          `本次运行命中 ${value.hitCount ?? 0} 次${value.logErrors ? ` · 日志写入失败 ${value.logErrors} 次` : ''}`,
          `日志：${value.guardLogPath ?? guardConfig.guardLogPath}`,
          ...(Array.isArray(value.hits) && value.hits.length > 0
            ? value.hits.map((entry) => `- ${entry.ts} · ${entry.mode} · ${entry.rule} · ${entry.tool} · agent ${entry.agent ?? '?'}`)
            : []),
        ]
        return text(lines.join('\n'))
      },
    },
    execute: async (args) => {
      const input = args ?? {}
      if (input.op === 'log') {
        const limit = Number.isInteger(input.limit) ? input.limit : 20
        return { ok: true, op: 'log', ...readGuardLog(service.config, limit) }
      }
      if (input.op !== 'status') {
        return fail('E_INPUT', 'op 必须是 status|log')
      }
      const state = service.guardState ?? {}
      const guardConfig = service.config.guard
      return {
        ok: true,
        op: 'status',
        installed: state.installed === true,
        error: state.error ?? null,
        installedAt: state.installedAt ?? null,
        mode: guardConfig.mode,
        enabled: guardConfig.enabled,
        rules: guardConfig.rules.map((rule) => ({
          id: rule.id,
          tools: [...rule.tools],
          source: rule.source,
          reason: rule.reason,
          enabled: rule.enabled,
        })),
        hits: Array.isArray(state.hits) ? state.hits.slice(-10) : [],
        hitCount: Array.isArray(state.hits) ? state.hits.length : 0,
        logErrors: state.logErrors ?? 0,
        guardLogPath: service.config.guardLogPath,
      }
    },
  }
}

/**
 * 创建预编排三件套（仅在 orchestration.toolsEnabled===true 时由装配层注册）。
 * @param {{config: object, flowConfig: object, guardState: object, engineResolver: object, workingDirectory?: object, log?: Function}} service
 */
export function createKeeperTools(service) {
  return [composeTool(service), learnTool(service), guardTool(service)]
}
