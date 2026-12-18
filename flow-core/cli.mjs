#!/usr/bin/env node
/**
 * flow-core CLI（纯 Node，零依赖）。
 *
 * 命令：
 *   node cli.mjs run <flow.json> [--journal <dir>] [--run-id <id>] [--resume <runId>]
 *                              [--set key=value]... [--delay-scale <n>] [--quiet]
 *   node cli.mjs inspect <runId> [--journal <dir>] [--verify]
 *   node cli.mjs verify <runId>  [--journal <dir>]
 *   node cli.mjs list            [--journal <dir>] [--limit <n>]
 *
 * 输出约定：
 *   - stdout：事件流 JSONL（每行一个 run/node 生命周期事件，便于 `| jq` / 落盘）；
 *   - stderr：人类摘要（--quiet 可抑制摘要，但事件流仍输出）；
 *   - 退出码：0=succeeded，2=completed_with_errors，1=failed/cancelled，3=DSL 校验失败，4=用法错误。
 */

import fs from 'node:fs'
import path from 'node:path'
import process from 'node:process'

import {
  FlowEngine,
  DemoSessionExecutor,
  systemClock,
  compile,
  validateFlowDefinition,
  readJournal,
  verifyJournal,
  replayJournal,
  journalFilePath,
  ERROR_CODES,
  FlowError,
  normalizeError,
} from './index.js'

const EXIT = Object.freeze({ OK: 0, FAILED: 1, SOFT: 2, DSL: 3, USAGE: 4 })

/** 解析命令行。 @param {string[]} argv */
function parseArgs(argv) {
  const [command, ...rest] = argv
  /** @type {{ command: string, positionals: string[], flags: Record<string, any> }} */
  const parsed = { command: command ?? 'help', positionals: [], flags: {} }
  for (let index = 0; index < rest.length; index += 1) {
    const token = rest[index]
    if (!token.startsWith('--')) {
      parsed.positionals.push(token)
      continue
    }
    const key = token.slice(2)
    if (key === 'quiet' || key === 'verify' || key === 'help') {
      parsed.flags[key] = true
      continue
    }
    const value = rest[index + 1]
    if (value === undefined || value.startsWith('--')) fail(`参数 --${key} 缺少取值`)
    index += 1
    if (key === 'set') {
      parsed.flags.set = [...(parsed.flags.set ?? []), value]
    } else {
      parsed.flags[key] = value
    }
  }
  return parsed
}

/** @returns {never} */
function fail(message, code = 'E_USAGE') {
  const error = new Error(message)
  /** @type {any} */ (error).code = code
  throw error
}

/** 读取流程 JSON 文件。 */
function readFlowFile(file) {
  if (!fs.existsSync(file)) fail(`流程文件不存在：${file}`, ERROR_CODES.E_USAGE)
  let raw
  try {
    raw = JSON.parse(fs.readFileSync(file, 'utf8'))
  } catch (err) {
    fail(`流程文件不是合法 JSON（${file}）：${/** @type {Error} */ (err).message}`, ERROR_CODES.E_FLOW_JSON_PARSE)
  }
  return raw
}

/** --set key=value → 变量覆盖（尝试 JSON 解析，失败按字符串）。 */
function parseSetFlags(list) {
  /** @type {Record<string, unknown>} */
  const variables = {}
  for (const item of list ?? []) {
    const index = item.indexOf('=')
    if (index <= 0) fail(`--set 需要 key=value 形式，收到：${item}`)
    const key = item.slice(0, index)
    const rawValue = item.slice(index + 1)
    try {
      variables[key] = JSON.parse(rawValue)
    } catch {
      variables[key] = rawValue
    }
  }
  return variables
}

/** 事件 JSONL 输出器（stdout）。 */
function attachEventStream(engine) {
  engine.onAny((event) => {
    process.stdout.write(`${JSON.stringify({ ts: event.ts, type: event.type, runId: event.runId, nodeId: event.nodeId, payload: event.payload })}\n`)
  })
}

/** 人类摘要（stderr）。 */
function printSummary(result, journalDir, quiet) {
  if (quiet) return
  const nodes = Object.values(result.nodes ?? {})
  const counts = {}
  for (const node of nodes) counts[node.status] = (counts[node.status] ?? 0) + 1
  const statusText = Object.entries(counts).map(([status, count]) => `${status}:${count}`).join(' ')
  process.stderr.write(
    `[flow-core] run=${result.runId} status=${result.status} nodes=[${statusText}] ${result.stats?.durationMs ?? 0}ms journal=${journalFilePath(journalDir, result.runId)}\n`,
  )
  if (result.result !== null && result.result !== undefined) {
    process.stderr.write(`[flow-core] result=${JSON.stringify(result.result)}\n`)
  }
  if (result.error) process.stderr.write(`[flow-core] error=${result.error.code}: ${result.error.message}\n`)
}

/** 根据 DSL 的 dslVersion 决定退出码 3 的错误。 */
function isDslError(error) {
  return /^(E_FLOW_|E_DSL_|E_EXPR_|E_FLOW)/.test(String(error?.code ?? ''))
}

/** 准备流程（兼容内核 DSL 与 docs/04 风格 DSL；校验错误走 compile 的 violations 形状）。 */
function prepareFlow(raw) {
  const compiled = compile(raw, { sourcePath: '<cli>' })
  if (!compiled.ok) {
    throw new FlowError(ERROR_CODES.E_FLOW_SCHEMA, `DSL 校验失败（${compiled.violations.length} 条）`, {
      violations: compiled.violations,
    })
  }
  return { flow: compiled.flow, graph: compiled.graph, rawDsl: raw }
}

/** executors：默认 DemoSessionExecutor（模拟延迟/失败；调用日志落在 journal 目录）。 */
function createExecutors(journalDir, delayScale) {
  const invocationLog = path.join(journalDir, 'executor-invocations.jsonl')
  const logInvocation = (record) => {
    fs.mkdirSync(journalDir, { recursive: true })
    fs.appendFileSync(invocationLog, `${JSON.stringify(record)}\n`, 'utf8')
  }
  const demo = new DemoSessionExecutor({ delayScale, logInvocation, now: () => Date.now() })
  return { executors: { default: demo, session: demo, demo }, invocationLog }
}

async function commandRun(parsed) {
  const flowFile = parsed.positionals[0]
  if (!flowFile) fail('用法：node cli.mjs run <flow.json> [--journal <dir>] [--resume <runId>]')
  const journalDir = parsed.flags.journal ?? '.flow-journal'
  const delayScale = parsed.flags['delay-scale'] !== undefined ? Number(parsed.flags['delay-scale']) : 1
  if (!Number.isFinite(delayScale) || delayScale < 0) fail('--delay-scale 必须是非负数')
  const raw = readFlowFile(flowFile)
  const { flow, graph, rawDsl } = prepareFlow(raw)
  const { executors, invocationLog } = createExecutors(journalDir, delayScale)
  const engine = new FlowEngine({ executors, clock: systemClock() })
  attachEventStream(engine)
  const variables = parseSetFlags(parsed.flags.set)
  const resumeRunId = parsed.flags.resume
  try {
    const result = resumeRunId
      ? await engine.resume({ flow, graph, rawDsl }, resumeRunId, {
          journalDir,
          ...(Object.keys(variables).length > 0 ? { variables } : {}),
        })
      : await engine.run({ flow, graph, rawDsl }, {
          ...(parsed.flags['run-id'] !== undefined ? { runId: parsed.flags['run-id'] } : {}),
          ...(Object.keys(variables).length > 0 ? { variables } : {}),
          journalDir,
        })
    printSummary(result, journalDir, parsed.flags.quiet)
    if (resumeRunId && result.alreadyCompleted) {
      process.stderr.write(`[flow-core] run ${result.runId} 已收口（alreadyCompleted），未执行任何节点\n`)
    }
    process.stderr.write(`[flow-core] 执行器调用日志：${invocationLog}\n`)
    if (result.status === 'succeeded') return EXIT.OK
    if (result.status === 'completed_with_errors') return EXIT.SOFT
    return EXIT.FAILED
  } catch (err) {
    const info = err instanceof FlowError ? err : normalizeError(err)
    process.stderr.write(`${JSON.stringify({ ok: false, error: { code: info.code, message: info.message, details: info.details } })}\n`)
    return isDslError(info) ? EXIT.DSL : EXIT.FAILED
  }
}

function resolveRunId(parsed) {
  const runId = parsed.positionals[0]
  if (!runId) fail(`用法：node cli.mjs ${parsed.command} <runId> [--journal <dir>]`)
  return runId
}

function commandInspect(parsed) {
  const runId = resolveRunId(parsed)
  const journalDir = parsed.flags.journal ?? '.flow-journal'
  const read = readJournal({ dir: journalDir, runId })
  if (parsed.flags.verify) {
    const verified = verifyJournal(read.entries)
    process.stdout.write(`${JSON.stringify({ runId, verify: verified })}\n`)
  }
  for (const entry of read.entries) process.stdout.write(`${JSON.stringify(entry)}\n`)
  const state = replayJournal(read.entries)
  const summary = {
    runId,
    flowId: state.flowId,
    flowHash: state.flowHash,
    status: state.final?.status ?? (state.interrupted.length > 0 ? 'interrupted' : 'running'),
    variables: state.variables,
    nodes: Object.fromEntries(
      [...state.nodeStates].map(([nodeId, nodeState]) => [
        nodeId,
        { status: nodeState.status, attempts: nodeState.attempts, sessionId: nodeState.sessionId ?? state.sessionIds.get(nodeId) ?? null },
      ]),
    ),
    final: state.final,
    truncatedTail: read.truncatedTail,
  }
  process.stderr.write(`${JSON.stringify(summary)}\n`)
  return EXIT.OK
}

function commandVerify(parsed) {
  const runId = resolveRunId(parsed)
  const journalDir = parsed.flags.journal ?? '.flow-journal'
  const read = readJournal({ dir: journalDir, runId })
  const verified = verifyJournal(read.entries)
  process.stdout.write(`${JSON.stringify({ runId, path: read.path, entries: read.entries.length, truncatedTail: read.truncatedTail, ...verified })}\n`)
  return verified.ok ? EXIT.OK : EXIT.FAILED
}

function commandList(parsed) {
  const journalDir = parsed.flags.journal ?? '.flow-journal'
  const limit = parsed.flags.limit !== undefined ? Number(parsed.flags.limit) : 20
  if (!fs.existsSync(journalDir)) {
    process.stdout.write(`${JSON.stringify({ runs: [], journalDir })}\n`)
    return EXIT.OK
  }
  const files = fs
    .readdirSync(journalDir)
    .filter((name) => name.endsWith('.jsonl'))
    .map((name) => {
      const file = path.join(journalDir, name)
      return { runId: name.slice(0, -'.jsonl'.length), file, mtime: fs.statSync(file).mtimeMs }
    })
    .sort((a, b) => b.mtime - a.mtime)
    .slice(0, Number.isFinite(limit) && limit > 0 ? limit : 20)
  const runs = files.map(({ runId, file }) => {
    try {
      const read = readJournal({ dir: journalDir, runId })
      const state = replayJournal(read.entries)
      return {
        runId,
        flowId: state.flowId,
        status: state.final?.status ?? (state.interrupted.length > 0 ? 'interrupted' : 'running'),
        journalPath: file,
      }
    } catch {
      return { runId, status: 'corrupt', journalPath: file }
    }
  })
  process.stdout.write(`${JSON.stringify({ runs })}\n`)
  return EXIT.OK
}

function printHelp() {
  process.stderr.write(
    [
      'flow-core MVP CLI',
      '  run <flow.json> [--journal <dir>] [--run-id <id>] [--resume <runId>] [--set k=v]... [--delay-scale <n>] [--quiet]',
      '  resume <runId> <flow.json> [--journal <dir>] [--delay-scale <n>]   # 等价于 run <flow> --resume <runId>',
      '  inspect <runId> [--journal <dir>] [--verify]',
      '  verify <runId> [--journal <dir>]',
      '  list [--journal <dir>] [--limit <n>]',
      '',
    ].join('\n'),
  )
}

async function main() {
  const parsed = parseArgs(process.argv.slice(2))
  switch (parsed.command) {
    case 'run':
      return commandRun(parsed)
    case 'resume': {
      // 便捷写法：resume <runId> <flow.json>（等价 run <flow> --resume <runId>）
      const runId = parsed.positionals[0]
      if (!runId) fail('用法：node cli.mjs resume <runId> <flow.json> [--journal <dir>]')
      parsed.flags.resume = runId
      parsed.positionals = parsed.positionals.slice(1)
      return commandRun(parsed)
    }
    case 'inspect':
      return commandInspect(parsed)
    case 'verify':
      return commandVerify(parsed)
    case 'list':
      return commandList(parsed)
    case 'help':
    case '--help':
    case '-h':
      printHelp()
      return EXIT.OK
    default:
      printHelp()
      return EXIT.USAGE
  }
}

main()
  .then((code) => {
    process.exitCode = code
  })
  .catch((err) => {
    const info = err instanceof FlowError ? err : normalizeError(err, { fallbackCode: ERROR_CODES.E_USAGE })
    process.stderr.write(`${JSON.stringify({ ok: false, error: { code: info.code, message: info.message, details: info.details } })}\n`)
    process.exitCode = isDslError(info) ? EXIT.DSL : EXIT.USAGE
  })
