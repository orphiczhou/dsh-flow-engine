/**
 * T-U36：预编排 compose（原 orch-keeper 的 compose 迁入 flow-engine）。
 *
 * 输入编排意图（pattern + 槽位）→ 确定性地组装成**当前 flow-core 可编译的现代 flow DSL**
 * （`id/title/variables/limits{nodeTimeoutMs,maxRunMs,maxNodes}/nodes[type,title,config]/edges`，
 * 含 start/end 控制节点）。本模块不做模型调用；无副作用（持久化由 tools 层负责）。
 *
 * 校验口径：不再携带旧 keeper 的 `lib/validate.js`（第二套校验器）；所有产物与 playbook 模板
 * 统一经 `flow-core` 的 `compile(flow, { engineFace: 'flow' })` 校验（失败 fail-closed）。
 * 旧 playbook 文件（`dslVersion:'0.1'`）只读兼容、不重写。
 *
 * @module lib/orch-compose
 */

const CORE_ENTRY_URL = new URL('../flow-core/index.js', import.meta.url)

/** 每个组装的 session 节点共享的输出契约。 */
export function nodeOutputSchema() {
  return {
    type: 'object',
    required: ['result'],
    properties: {
      result: { type: 'string', description: '本节点的最终产出（简洁、可被下游直接引用）' },
      notes: { type: 'string', description: '可选：要点、假设、风险或下一步提示' },
    },
  }
}

/** 现代 DSL 的 session 节点（title + config；重试沿用 keeper 语义：失败再试一次）。 */
function sessionNode(id, title, prompt) {
  return {
    id,
    type: 'session',
    title,
    config: {
      prompt,
      outputSchema: nodeOutputSchema(),
      retry: { max: 1, backoffMs: 0 },
    },
  }
}

function edge(from, to) {
  return { from, to }
}

/**
 * 统一经 flow-core compile 校验流程（缺省 `engineFace: 'flow'`；模板校验可传 `'dag'`）。
 * 返回 `{ ok, violations, flowHash, warnings }`；flow-core 不可用/无 compile 时 `ok:false, unavailable:true`。
 *
 * PR-03 实机修复（模板校验通道与运行期装配同源）：`options.skillCatalog`（引擎装配期注入的
 * `{catalog, sha256}` 包装）仅当调用方携带时原样透传给 flow-core compile——本层不验形
 * （形状校验唯一实现在内核 compile/createEngine）；未携带时与现状逐字一致（不改变 flow 面
 * 与其他调用方行为）。
 *
 * @param {object} flow
 * @param {{engineFace?: 'flow'|'dag', skillCatalog?: {catalog: unknown, sha256: string}}} [options]
 */
export async function compileWithFlowCore(flow, options = {}) {
  const engineFace = options.engineFace === 'dag' ? 'dag' : 'flow'
  const compileOptions =
    options.skillCatalog !== undefined ? { engineFace, skillCatalog: options.skillCatalog } : { engineFace }
  let module
  try {
    module = await import(CORE_ENTRY_URL.href)
  } catch (error) {
    return {
      ok: false,
      unavailable: true,
      violations: [
        {
          code: 'E_FLOW_CONFIG',
          path: '',
          message: `flow-core 不可用（无法加载 compile）：${error instanceof Error ? error.message : String(error)}`,
        },
      ],
    }
  }
  if (typeof module.compile !== 'function') {
    return {
      ok: false,
      unavailable: true,
      violations: [{ code: 'E_FLOW_CONFIG', path: '', message: 'flow-core 入口未导出 compile（无法校验流程）' }],
    }
  }
  let result
  try {
    result = module.compile(flow, compileOptions)
  } catch (error) {
    return {
      ok: false,
      violations: [
        {
          code: 'E_FLOW_INVALID',
          path: '',
          message: `flow-core compile 抛错：${error instanceof Error ? error.message : String(error)}`,
        },
      ],
    }
  }
  const violations = Array.isArray(result?.violations) ? result.violations : []
  return {
    ok: result?.ok === true && violations.length === 0,
    violations,
    flowHash: result?.flowHash ?? null,
    warnings: Array.isArray(result?.warnings) ? result.warnings : [],
    engineFace,
    flow: result?.flow ?? null,
  }
}

/** fanout 路数：严格校验 2..4 整数，缺省 3（fail-closed，不 clamp / 不静默回退；D-07 后口径）。 */
function normalizeAngles(raw) {
  if (raw === undefined) return { ok: true, angles: 3 }
  if (!Number.isInteger(raw) || raw < 2 || raw > 4) {
    return {
      ok: false,
      message: `angles 必须是 2..4 的整数（收到 ${raw === null ? 'null' : JSON.stringify(raw)}）`,
    }
  }
  return { ok: true, angles: raw }
}

/**
 * 构建 pattern 节点/边。
 * @param {'three-step'|'critic'|'fanout'} pattern
 * @param {{angles?: number}} options
 */
export function patternOf(pattern, options = {}) {
  if (pattern === 'three-step') {
    return {
      nodes: [
        sessionNode('plan', '方案',
          '你是方案节点。基于 {{vars.objective}} 给出可执行的分步方案：目标、步骤、验收标准。不要调用任何工具，不要执行任务本身。'),
        sessionNode('execute', '执行',
          '你是执行节点。按上游方案执行 {{vars.objective}}。\n方案：{{nodes.plan.output}}\n只输出结果与关键过程，不要调用工具。'),
        sessionNode('verify', '校验',
          '你是校验节点。核对执行结果是否满足目标与验收标准，指出缺口。\n目标：{{vars.objective}}\n执行结果：{{nodes.execute.output}}\n不要调用工具。'),
      ],
      edges: [edge('plan', 'execute'), edge('execute', 'verify')],
      first: 'plan',
      last: 'verify',
    }
  }
  if (pattern === 'critic') {
    return {
      nodes: [
        sessionNode('draft', '起草',
          '你是起草节点。针对 {{vars.objective}} 产出一版完整初稿。不要调用工具。'),
        sessionNode('critic', '评审',
          '你是评审节点。以严格标准评审初稿：问题清单（按严重度排序）+ 每条的可操作修改建议。\n目标：{{vars.objective}}\n初稿：{{nodes.draft.output}}\n不要调用工具。'),
        sessionNode('revise', '定稿',
          '你是定稿节点。按评审意见修订初稿，输出最终版本并说明每处改动。\n目标：{{vars.objective}}\n初稿：{{nodes.draft.output}}\n评审：{{nodes.critic.output}}\n不要调用工具。'),
      ],
      edges: [edge('draft', 'critic'), edge('critic', 'revise')],
      first: 'draft',
      last: 'revise',
    }
  }
  if (pattern === 'fanout') {
    const checked = normalizeAngles(options.angles)
    if (!checked.ok) throw new Error(checked.message)
    const angles = checked.angles
    const nodes = [
      sessionNode('plan', '拆解',
        '你是拆解节点。把 {{vars.objective}} 拆成互不重叠、可并行的子任务，并给每个子任务一个明确标题与产出定义。不要调用工具。'),
      sessionNode('merge', '汇总',
        '你是汇总节点。合并各并行分支的结论，去重、消解冲突、标出仍不确定处，给出统一结论。\n目标：{{vars.objective}}\n拆解：{{nodes.plan.output}}\n'
          + Array.from({ length: angles }, (_, index) => `分支${index + 1}：{{nodes.lane${index + 1}.output}}`).join('\n')
          + '\n不要调用工具。'),
    ]
    const edges = [edge('plan', 'merge')]
    for (let index = 1; index <= angles; index += 1) {
      nodes.splice(index, 0, sessionNode(`lane${index}`, `并行分支 ${index}`,
        `你是并行分支节点（第 ${index}/${angles} 路）。按拆解结果独立完成属于你的那一路子任务，不要等待其他分支。\n目标：{{vars.objective}}\n拆解：{{nodes.plan.output}}\n不要调用工具。`))
      edges.push(edge('plan', `lane${index}`))
      edges.push(edge(`lane${index}`, 'merge'))
    }
    return { nodes, edges, first: 'plan', last: 'merge' }
  }
  throw new Error(`unknown pattern ${pattern}`)
}

/** Normalize arbitrary text into a safe slug. */
export function slug(text, fallback = 'flow') {
  const value = String(text ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, '-')
    .replace(/^[-.]+|[-.]+$/g, '')
    .slice(0, 48)
  return value || fallback
}

function asString(value) {
  if (value === undefined || value === null) return ''
  return typeof value === 'string' ? value : JSON.stringify(value)
}

/** 计算节点 indegree / sinks（custom 与 start/end 接线用）。 */
function graphFacts(nodes, edges) {
  const ids = new Set(nodes.map((entry) => entry.id))
  const indegree = new Map(nodes.map((entry) => [entry.id, 0]))
  for (const entry of edges) {
    if (ids.has(entry.to)) indegree.set(entry.to, indegree.get(entry.to) + 1)
  }
  const roots = nodes.filter((entry) => indegree.get(entry.id) === 0).map((entry) => entry.id)
  const hasOut = new Set(edges.map((entry) => entry.from))
  const sinks = nodes.filter((entry) => !hasOut.has(entry.id)).map((entry) => entry.id)
  return { indegree, roots, sinks }
}

/**
 * 组装现代 flow DSL（start/end 接线：start→全部根节点，全部汇节点→end）。
 */
function buildModernFlow({ flowId, name, pattern, config, sessionNodes, patternEdges, last }) {
  const { roots, sinks } = graphFacts(sessionNodes, patternEdges)
  const variables = { objective: { type: 'string', required: true, description: '目标' } }
  if (pattern === 'fanout') variables.angles = { type: 'string', required: false, description: '并行角度说明' }
  const startEdges = roots.map((id) => edge('start', id))
  const endEdges = (sinks.length > 0 ? sinks : [last]).map((id) => edge(id, 'end'))
  const finalId = sinks.length > 0 ? sinks[sinks.length - 1] : last
  return {
    id: flowId,
    title: name,
    variables,
    limits: {
      nodeTimeoutMs: config.nodeTimeoutMs,
      maxRunMs: config.maxRunMs,
      maxNodes: config.maxNodes,
    },
    nodes: [
      { id: 'start', type: 'start', title: '开始' },
      ...sessionNodes,
      { id: 'end', type: 'end', title: '结束', config: { value: { obj: { result: `@nodes.${finalId}.output` } } } },
    ],
    edges: [...startEdges, ...patternEdges, ...endEdges],
    // 供 buildRunPrompt 拓扑序展示用（不写进 flow 顶层，保持 schema 闭集）
    __last: finalId,
  }
}

/**
 * Compose a flow from intent.
 * @param {{config: object}} service keeper service（config = orch 配置）
 * @param {object} input tool args
 */
export function composeFlow(service, input) {
  const config = service.config
  const pattern = input?.pattern
  const objective = input?.objective
  if (typeof objective !== 'string' || objective.trim() === '') {
    return { ok: false, code: 'E_INPUT', message: 'objective 必须是非空字符串' }
  }
  const name = typeof input.name === 'string' && input.name.trim() !== ''
    ? input.name.trim()
    : `${pattern}:${slug(objective, 'objective')}`

  let sessionNodes
  let patternEdges
  let last
  if (pattern === 'custom') {
    if (!Array.isArray(input.nodes) || input.nodes.length === 0) {
      return { ok: false, code: 'E_INPUT', message: 'pattern=custom 时必须提供 nodes[]' }
    }
    if (!Array.isArray(input.edges)) {
      return { ok: false, code: 'E_INPUT', message: 'pattern=custom 时必须提供 edges[]' }
    }
    sessionNodes = input.nodes.map((entry, index) => {
      const id = typeof entry?.id === 'string' && entry.id !== '' ? entry.id : `step${index + 1}`
      const title = typeof entry?.label === 'string' && entry.label !== '' ? entry.label : id
      if (typeof entry?.prompt !== 'string' || entry.prompt.trim() === '') return null
      return sessionNode(id, title, entry.prompt)
    })
    if (sessionNodes.some((entry) => entry === null)) {
      return { ok: false, code: 'E_INPUT', message: 'pattern=custom 的每个 node 都需要非空 prompt' }
    }
    patternEdges = input.edges.map((entry) => ({ from: String(entry?.from ?? ''), to: String(entry?.to ?? '') }))
    const { sinks } = graphFacts(sessionNodes, patternEdges)
    last = sinks.length === 1 ? sinks[0] : sessionNodes[sessionNodes.length - 1].id
  } else if (pattern === 'three-step' || pattern === 'critic' || pattern === 'fanout') {
    if (pattern === 'fanout') {
      const checked = normalizeAngles(input.angles)
      if (!checked.ok) return { ok: false, code: 'E_INPUT', message: checked.message }
    }
    const built = patternOf(pattern, { angles: input.angles })
    sessionNodes = built.nodes
    patternEdges = built.edges
    last = built.last
  } else {
    return {
      ok: false,
      code: 'E_INPUT',
      message: `pattern 必须是 three-step|critic|fanout|custom（收到 ${String(pattern)}）`,
    }
  }

  const flowId = `${pattern === 'custom' ? 'custom' : pattern}.${slug(name, 'flow')}`
  const flow = buildModernFlow({
    flowId,
    name,
    pattern,
    config,
    sessionNodes,
    patternEdges,
    last,
  })
  // 不把内部提示键写进 flow（schema 未知顶层键会告警/拒绝）
  delete flow.__last

  const declared = flow.variables
  const runVars = { objective }
  if (input.vars && typeof input.vars === 'object' && !Array.isArray(input.vars)) {
    for (const [key, value] of Object.entries(input.vars)) {
      if (key === 'objective') continue
      if (!(key in declared)) {
        return { ok: false, code: 'E_INPUT', message: `vars.${key} 未在流程声明中定义` }
      }
      runVars[key] = asString(value)
    }
  }
  for (const [key, spec] of Object.entries(declared)) {
    if (spec.required === true && (runVars[key] === undefined || runVars[key] === '')) {
      return { ok: false, code: 'E_INPUT', message: `缺少必填变量 vars.${key}` }
    }
  }

  const playbookId = `${slug(pattern, 'flow')}-${slug(input.playbook ?? objective, 'objective')}`
  const runPrompt = buildRunPrompt(flow, runVars)
  return { ok: true, flow, id: flowId, vars: runVars, playbookId, runPrompt }
}

/**
 * Build the exact `flow_run` instruction for the calling agent.
 * @param {object} flow
 * @param {Record<string, string>} vars
 */
export function buildRunPrompt(flow, vars) {
  const nodes = Array.isArray(flow.nodes) ? flow.nodes : []
  const edges = Array.isArray(flow.edges) ? flow.edges : []
  const order = []
  const remaining = new Set(nodes.map((entry) => entry.id))
  const indegree = new Map(nodes.map((entry) => [entry.id, 0]))
  for (const entry of edges) {
    if (indegree.has(entry.to)) indegree.set(entry.to, indegree.get(entry.to) + 1)
  }
  while (remaining.size > 0) {
    const ready = nodes.filter((entry) => remaining.has(entry.id) && indegree.get(entry.id) === 0)
    if (ready.length === 0) {
      order.push(...remaining)
      break
    }
    for (const entry of ready) {
      order.push(entry.id)
      remaining.delete(entry.id)
      for (const candidate of edges) {
        if (candidate.from === entry.id && indegree.has(candidate.to)) {
          indegree.set(candidate.to, indegree.get(candidate.to) - 1)
        }
      }
    }
  }
  const labels = new Map(nodes.map((entry) => [entry.id, entry.config?.prompt !== undefined ? (entry.title ?? entry.label ?? entry.id) : (entry.title ?? entry.label ?? entry.id)]))
  const executable = order.filter((id) => {
    const node = nodes.find((entry) => entry.id === id)
    return !node || (node.type !== 'start' && node.type !== 'end')
  })
  const varLines = Object.entries(vars ?? {}).map(([key, value]) => `  ${key}: ${JSON.stringify(value)}`)
  return [
    '本流程已通过确定性校验。执行方式（硬约束，不要改用其他编排途径）：',
    '1. 保留本工具返回的 `flow` 对象原样（不要改写节点 prompt/schema/edges）。',
    '2. 只调用一次 `flow_run`：',
    '   flow_run({',
    `     flow: <上一步返回的 flow 对象>,`,
    `     vars: {`,
    ...varLines,
    '     }',
    '   })',
    '3. flow 执行顺序（由 edges 决定，按拓扑序）：',
    ...executable.map((id, index) => `   ${index + 1}. ${id} — ${labels.get(id)}`),
    '4. 不要用 subagent 手工复刻本流程；不要删节点或换模型；节点失败时用 flow_resume 重试。',
  ].join('\n')
}
