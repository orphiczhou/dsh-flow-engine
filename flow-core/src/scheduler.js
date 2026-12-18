/**
 * 确定性调度器（纯逻辑，不 import DSH API）。
 *
 * 设计要点：
 * 1. **确定性**：候选就绪节点按 `(定义顺序 index, 节点 id 字典序)` 排序后取第一个执行；
 *    拓扑排序用稳定 Kahn（同层候选按同一排序键），保证"同输入 → 同执行序"。
 * 2. **分支语义**：
 *    - 普通节点（非 join）多入边 = **OR 合并**：只要至少一条入边 taken 就执行，否则 skipped；
 *    - join 节点 = **ALL 汇合**（MVP 唯一实现，`mode:"any"` 装载期即拒）：全部入边 taken 才执行，否则 skipped；
 *    - 节点被 skipped 后，其所有出边标记为 not_taken，并级联到下游（由 computeResolution 迭代到不动点）。
 * 3. **阻塞判定**：节点只有在"全部入边已解析（taken/not_taken）"后才可能就绪/跳过。
 * 4. **环路**：装载期 Kahn 检测，抛 E_FLOW_CYCLE（含剩余节点明细）。
 * 5. **状态机**（闭集）：pending → running → succeeded | failed | skipped。
 */

import { ERROR_CODES, flowError } from './errors.js'
import { compareStrings, isPlainObject } from './util.js'

/** 节点状态闭集。 */
export const NODE_STATUS = Object.freeze({
  PENDING: 'pending',
  RUNNING: 'running',
  SUCCEEDED: 'succeeded',
  FAILED: 'failed',
  SKIPPED: 'skipped',
})

/** 边状态闭集。 */
export const EDGE_STATUS = Object.freeze({
  PENDING: 'pending',
  TAKEN: 'taken',
  NOT_TAKEN: 'not_taken',
})

/**
 * 边唯一键（同一对节点只允许一条边，装载期已校验）。
 * @param {{ from: string, to: string }} edge
 * @returns {string}
 */
export function edgeKey(edge) {
  return `${edge.from}->${edge.to}`
}

/**
 * 节点排序键：主键 = 定义顺序，次键 = id 字典序（稳定 tie-break）。
 * @param {{ index: number, id: string }} node
 * @returns {[number, string]}
 */
export function orderKey(node) {
  return [node.index, node.id]
}

/**
 * 稳定比较器。
 * @param {{ index: number, id: string }} a
 * @param {{ index: number, id: string }} b
 * @returns {number}
 */
export function compareNodes(a, b) {
  if (a.index !== b.index) return a.index - b.index
  return compareStrings(a.id, b.id)
}

/**
 * 分析流程结构：邻接表、拓扑序、起止节点。含环检测（抛 E_FLOW_CYCLE）。
 *
 * PR-04（D-14 有环 DAG 回边）：`options.dagFace === true` 时启用回边分类——`back:true` 边参与 SCC 归域、
 * 从骨架拓扑中排除；分类违规（face / not-in-cycle / multi-backedge）抛 `E_CYCLE_CONFIG`。
 * 无 `back` 边的流程（无论面）走 M1 原路径，产物逐字段不变。
 *
 * @param {{ nodes: Array<Record<string, any>>, edges: Array<Record<string, any>> }} flow
 * @param {{ dagFace?: boolean }} [options]
 * @returns {{
 *   nodes: Array<any>,
 *   edges: Array<any>,
 *   nodeById: Map<string, any>,
 *   inEdges: Map<string, any[]>,
 *   outEdges: Map<string, any[]>,
 *   startIds: string[],
 *   endIds: string[],
 *   topologicalOrder: string[],
 *   cycleRegions: Array<Record<string, any>>,
 *   cycleBackEdgeKeys: Set<string>,
 * }}
 */
export function analyzeFlow(flow, options = {}) {
  const rawNodes = Array.isArray(flow?.nodes) ? flow.nodes : []
  const rawEdges = Array.isArray(flow?.edges) ? flow.edges : []

  /** @type {Array<any>} */
  const nodes = rawNodes.map((node, index) => ({ ...node, index: node.index ?? index }))
  /** @type {Map<string, any>} */
  const nodeById = new Map()
  for (const node of nodes) {
    if (typeof node.id !== 'string' || node.id === '') {
      flowError(ERROR_CODES.E_FLOW_SCHEMA, `节点 id 缺失（index=${node.index}）`)
    }
    if (nodeById.has(node.id)) {
      flowError(ERROR_CODES.E_FLOW_DUP_NODE_ID, `重复的节点 id "${node.id}"`, { nodeId: node.id })
    }
    nodeById.set(node.id, node)
  }

  /** @type {Map<string, any[]>} */
  const inEdges = new Map()
  /** @type {Map<string, any[]>} */
  const outEdges = new Map()
  for (const id of nodeById.keys()) {
    inEdges.set(id, [])
    outEdges.set(id, [])
  }

  /** @type {Array<any>} */
  const edges = rawEdges.map((edge, index) => {
    if (!edge || typeof edge.from !== 'string' || typeof edge.to !== 'string') {
      flowError(ERROR_CODES.E_FLOW_SCHEMA, `边结构非法（edges[${index}] 需要 from/to 字符串）`)
    }
    if (edge.from === edge.to) {
      flowError(ERROR_CODES.E_FLOW_EDGE_SELF, `不允许自环边 ${edge.from} -> ${edge.to}`, { ...edge })
    }
    if (!nodeById.has(edge.from) || !nodeById.has(edge.to)) {
      flowError(ERROR_CODES.E_FLOW_EDGE_REF, `边引用了不存在的节点：${edge.from} -> ${edge.to}`, { ...edge })
    }
    return { ...edge, index: edge.index ?? index }
  })

  for (const edge of edges) {
    if (outEdges.get(edge.from).some((item) => item.to === edge.to)) {
      flowError(ERROR_CODES.E_FLOW_DUP_EDGE, `重复的边 ${edge.from} -> ${edge.to}`, {
        from: edge.from,
        to: edge.to,
      })
    }
    outEdges.get(edge.from).push(edge)
    inEdges.get(edge.to).push(edge)
  }
  for (const list of outEdges.values()) list.sort((a, b) => a.index - b.index)
  for (const list of inEdges.values()) list.sort((a, b) => a.index - b.index)

  const startIds = nodes.filter((node) => node.type === 'start').map((node) => node.id)
  const endIds = nodes.filter((node) => node.type === 'end').map((node) => node.id)

  // —— PR-04（D-14）：回边分类（有 back 边才介入；无 back 边 = M1 路径零变化）——
  const cycle = classifyCycles(nodes, nodeById, edges, inEdges, outEdges, options.dagFace === true)
  let skeletonIn = inEdges
  let skeletonOut = outEdges
  if (cycle.backEdgeKeys.size > 0) {
    // 骨架 = 全图去掉回边（拓扑排序/环检测只看骨架——回边不参与骨架序）
    skeletonIn = new Map()
    skeletonOut = new Map()
    for (const id of nodeById.keys()) {
      skeletonIn.set(id, (inEdges.get(id) ?? []).filter((edge) => !cycle.backEdgeKeys.has(edgeKey(edge))))
      skeletonOut.set(id, (outEdges.get(id) ?? []).filter((edge) => !cycle.backEdgeKeys.has(edgeKey(edge))))
    }
  }

  const topologicalOrder = topoSort(nodes, nodeById, skeletonIn, skeletonOut)

  return {
    nodes,
    edges,
    nodeById,
    inEdges,
    outEdges,
    startIds,
    endIds,
    topologicalOrder,
    cycleRegions: cycle.regions,
    cycleBackEdgeKeys: cycle.backEdgeKeys,
  }
}

/**
 * PR-04 回边硬帽（D10）：`maxTraversals` 声明值上界（schema 校验同源引用）。
 */
export const CYCLE_MAX_TRAVERSALS = 64

/**
 * PR-04（D-14）回边分类：`back:true` 边 → SCC 归域（单回边/环闭集）。
 *
 * 规则（设计 §3.1，闭集错误）：
 * - 任一 `back:true` 边存在且 `dagFace !== true` → `E_CYCLE_CONFIG{kind:'face'}`（D1：仅 dag 面生效）；
 * - 回边两端不在同一多节点 SCC（不在任何环上）→ `E_CYCLE_CONFIG{kind:'not-in-cycle'}`；
 * - SCC 去掉其全部内部回边后仍成环（回边未闭合该环）→ `E_CYCLE_CONFIG{kind:'not-in-cycle'}`；
 * - 同一 SCC 有 >1 条内部回边 → `E_CYCLE_CONFIG{kind:'multi-backedge'}`；
 * - 多节点 SCC 无任何内部回边 → 不在分类层报（骨架拓扑排序以既有 `E_FLOW_CYCLE` 报未闭合环路）。
 *
 * 产出（无回边时恒空集——M1 行为零变化）：
 * - `regions`：每域 `{regionId, nodes[有序], entryId, backEdge, boundaryEdges, innerEdges}`；
 * - `backEdgeKeys`：回边 `from->to` 键集（骨架排除用）。
 *
 * @param {Array<any>} nodes
 * @param {Map<string, any>} nodeById
 * @param {Array<any>} edges
 * @param {Map<string, any[]>} inEdges
 * @param {Map<string, any[]>} outEdges
 * @param {boolean} dagFace
 * @returns {{ regions: Array<Record<string, any>>, backEdgeKeys: Set<string> }}
 */
function classifyCycles(nodes, nodeById, edges, inEdges, outEdges, dagFace) {
  /** @type {Array<any>} */
  const backEdges = edges.filter((edge) => edge.back === true)
  if (backEdges.length === 0) return { regions: [], backEdgeKeys: new Set() }
  if (!dagFace) {
    flowError(
      ERROR_CODES.E_CYCLE_CONFIG,
      `回边 back:true 只在 dag 引擎面可用（flow 面保持 M1 无环语义）：${backEdges[0].from} -> ${backEdges[0].to}`,
      { kind: 'face', edges: backEdges.map((edge) => ({ from: edge.from, to: edge.to })) },
    )
  }
  // —— SCC（Tarjan；节点按稳定序迭代 → 确定性分区号）——
  /** @type {Map<string, number>} */
  const sccOf = new Map()
  /** @type {Array<Array<string>>} */
  const sccs = []
  let sccIndex = 0
  const index = new Map()
  const low = new Map()
  const onStack = new Set()
  /** @type {string[]} */
  const stack = []
  let counter = 0
  /** @param {string} nodeId */
  const strongConnect = (nodeId) => {
    index.set(nodeId, counter)
    low.set(nodeId, counter)
    counter += 1
    stack.push(nodeId)
    onStack.add(nodeId)
    for (const edge of outEdges.get(nodeId) ?? []) {
      if (index.get(edge.to) === undefined) {
        strongConnect(edge.to)
        low.set(nodeId, Math.min(low.get(nodeId), low.get(edge.to)))
      } else if (onStack.has(edge.to)) {
        low.set(nodeId, Math.min(low.get(nodeId), index.get(edge.to)))
      }
    }
    if (low.get(nodeId) === index.get(nodeId)) {
      /** @type {string[]} */
      const members = []
      for (;;) {
        const member = stack.pop()
        onStack.delete(member)
        members.push(member)
        if (member === nodeId) break
      }
      sccs.push(members)
      for (const member of members) sccOf.set(member, sccIndex)
      sccIndex += 1
    }
  }
  for (const node of [...nodes].sort(compareNodes)) {
    if (index.get(node.id) === undefined) strongConnect(node.id)
  }
  // —— 回边归属校验：两端必须同处一个多节点 SCC（该边在真实环上）——
  for (const edge of backEdges) {
    const scc = sccOf.get(edge.from)
    if (scc !== sccOf.get(edge.to) || sccs[scc].length < 2) {
      flowError(
        ERROR_CODES.E_CYCLE_CONFIG,
        `回边 ${edge.from} -> ${edge.to} 不在任何环上（back:true 边必须闭合一个真实环）`,
        { kind: 'not-in-cycle', from: edge.from, to: edge.to },
      )
    }
  }
  // —— 逐域校验与建域（SCC 含 ≥2 节点且带内部回边者才是候选域）——
  /** @type {Array<Record<string, any>>} */
  const regions = []
  /** @type {Set<string>} */
  const backEdgeKeys = new Set()
  let regionSerial = 0
  // 确定性：按各 SCC 最小节点（稳定序）排序处理。
  const orderedSccs = sccs
    .map((members) => ({ members, min: members.slice().sort(compareNodesById)[0] }))
    .sort((a, b) => compareNodes(nodeById.get(a.min), nodeById.get(b.min)))
  for (const { members } of orderedSccs) {
    if (members.length < 2) continue
    const memberSet = new Set(members)
    const internalBack = edges.filter(
      (edge) => edge.back === true && memberSet.has(edge.from) && memberSet.has(edge.to),
    )
    if (internalBack.length === 0) continue // 未闭合环 → 骨架 topoSort 报 E_FLOW_CYCLE（既有语义）
    // 子骨架 = SCC 内部边 − 内部回边；仍成环 → 回边未闭合该环
    const internalKeys = new Set(internalBack.map((edge) => edgeKey(edge)))
    const subEdges = edges.filter(
      (edge) => memberSet.has(edge.from) && memberSet.has(edge.to) && !internalKeys.has(edgeKey(edge)),
    )
    if (graphHasCycle(members, subEdges)) {
      flowError(
        ERROR_CODES.E_CYCLE_CONFIG,
        `回边去掉后 ${members.slice().sort(compareNodesById).join(' -> ')} 域内仍有环（back:true 边未闭合该环；请检查域内其余边）`,
        { kind: 'not-in-cycle', nodes: members.slice().sort(compareNodesById) },
      )
    }
    if (internalBack.length > 1) {
      flowError(
        ERROR_CODES.E_CYCLE_CONFIG,
        `同一环存在多条回边（单环单回边闭集）：${internalBack.map((edge) => `${edge.from} -> ${edge.to}`).join(' | ')}`,
        { kind: 'multi-backedge', edges: internalBack.map((edge) => ({ from: edge.from, to: edge.to })) },
      )
    }
    const backEdge = internalBack[0]
    const regionNodes = members.slice().sort(compareNodesById)
    regions.push({
      regionId: `cycle-${regionSerial}`,
      nodes: regionNodes,
      entryId: backEdge.to,
      backEdge,
      // 边界边：域内 → 域外（迭代期间挂起 PENDING，出口轮才求值）。
      boundaryEdges: edges.filter(
        (edge) => memberSet.has(edge.from) && !memberSet.has(edge.to),
      ),
      // 重置集：域内非回边边（重臂时 PENDING；含指向 entry 的域内边；entry 域外入边天然不在其中）。
      innerEdges: edges.filter(
        (edge) => memberSet.has(edge.from) && memberSet.has(edge.to) && edge !== backEdge,
      ),
    })
    regionSerial += 1
    backEdgeKeys.add(edgeKey(backEdge))
  }
  return { regions, backEdgeKeys }
}

/** 稳定 id 比较（分类层内排序用；nodeById 值带 index）。 */
function compareNodesById(a, b) {
  return compareStrings(a, b)
}

/** Kahn 环检测（子骨架；仅限给定节点/边集）。 */
function graphHasCycle(nodeIds, edges) {
  const nodeSet = new Set(nodeIds)
  const indegree = new Map(nodeIds.map((id) => [id, 0]))
  const outList = new Map(nodeIds.map((id) => [id, /** @type {string[]} */ []]))
  for (const edge of edges) {
    if (!nodeSet.has(edge.from) || !nodeSet.has(edge.to)) continue
    indegree.set(edge.to, indegree.get(edge.to) + 1)
    outList.get(edge.from).push(edge.to)
  }
  let visited = 0
  const queue = nodeIds.filter((id) => indegree.get(id) === 0)
  while (queue.length > 0) {
    const current = queue.shift()
    visited += 1
    for (const next of outList.get(current) ?? []) {
      const left = indegree.get(next) - 1
      indegree.set(next, left)
      if (left === 0) queue.push(next)
    }
  }
  return visited !== nodeIds.length
}

/**
 * 稳定 Kahn 拓扑排序；存在环则抛 E_FLOW_CYCLE。
 * @param {Array<any>} nodes
 * @param {Map<string, any>} nodeById
 * @param {Map<string, any[]>} inEdges
 * @param {Map<string, any[]>} outEdges
 * @returns {string[]}
 */
export function topoSort(nodes, nodeById, inEdges, outEdges) {
  /** @type {Map<string, number>} */
  const indegree = new Map()
  for (const node of nodes) indegree.set(node.id, (inEdges.get(node.id) ?? []).length)

  /** @type {string[]} */
  let ready = nodes
    .filter((node) => indegree.get(node.id) === 0)
    .sort(compareNodes)
    .map((node) => node.id)
  /** @type {string[]} */
  const order = []

  while (ready.length > 0) {
    const current = ready.shift()
    order.push(current)
    for (const edge of outEdges.get(current) ?? []) {
      const next = indegree.get(edge.to) - 1
      indegree.set(edge.to, next)
      if (next === 0) {
        ready.push(edge.to)
        // 保持稳定：每次插入后按 (index, id) 重新排序
        ready.sort((a, b) => compareNodes(nodeById.get(a), nodeById.get(b)))
      }
    }
  }

  if (order.length !== nodes.length) {
    /** @type {string[]} */
    const remaining = nodes.filter((node) => !order.includes(node.id)).map((node) => node.id)
    const cycleNodes = findCycleNodes(remaining, outEdges)
    flowError(ERROR_CODES.E_FLOW_CYCLE, `流程存在环路（参与节点：${cycleNodes.join(' -> ')}）`, {
      nodes: cycleNodes,
      remaining,
    })
  }
  return order
}

/**
 * 在剩余（未被拓扑排序释放的）节点中找出真实环成员（DFS 回溯栈）。
 * 剩余集合包含环本身 + 环的下游；只报环成员，错误信息更精确。
 * @param {string[]} remaining
 * @param {Map<string, any[]>} outEdges
 * @returns {string[]}
 */
function findCycleNodes(remaining, outEdges) {
  const remainingSet = new Set(remaining)
  /** @type {Map<string, number>} 0=未访问 1=栈中 2=完成 */
  const color = new Map(remaining.map((id) => [id, 0]))
  /** @type {string[]} */
  let cycle = []

  /** @param {string} nodeId @param {string[]} stack @returns {boolean} */
  const dfs = (nodeId, stack) => {
    color.set(nodeId, 1)
    stack.push(nodeId)
    for (const edge of outEdges.get(nodeId) ?? []) {
      if (!remainingSet.has(edge.to)) continue
      const state = color.get(edge.to)
      if (state === 0) {
        if (dfs(edge.to, stack)) return true
      } else if (state === 1) {
        cycle = stack.slice(stack.indexOf(edge.to))
        return true
      }
    }
    stack.pop()
    color.set(nodeId, 2)
    return false
  }

  for (const nodeId of remaining) {
    if (color.get(nodeId) === 0) {
      if (dfs(nodeId, [])) return cycle
    }
  }
  return remaining
}

/**
 * 初始节点状态表。
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @returns {Map<string, any>}
 */
export function initialNodeStates(graph) {
  /** @type {Map<string, any>} */
  const states = new Map()
  for (const node of graph.nodes) {
    states.set(node.id, {
      nodeId: node.id,
      status: NODE_STATUS.PENDING,
      attempts: 0,
      output: null,
      outputs: {},
      error: null,
    })
  }
  return states
}

/**
 * 初始边状态表（全部 pending）。
 * PR-04（D-14）：回边种子 = `taken`（第 1 轮 entry 就绪 = 域外入边全终态 + 回边视为已走；
 * 后续轮次的回边状态由 `edge/selected` 事件覆盖）。无环图（`cycleBackEdgeKeys` 为空）逐字节不变。
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @returns {Map<string, string>}
 */
export function initialEdgeStates(graph) {
  /** @type {Map<string, string>} */
  const states = new Map()
  const backKeys = graph.cycleBackEdgeKeys instanceof Set ? graph.cycleBackEdgeKeys : null
  for (const edge of graph.edges) {
    states.set(edgeKey(edge), backKeys !== null && backKeys.has(edgeKey(edge)) ? EDGE_STATUS.TAKEN : EDGE_STATUS.PENDING)
  }
  return states
}

/**
 * PR-04（D-14）：cycle 域运行时视图（每帧一份；引擎侧持有并变更 `status / traversals / pendingDecision`）。
 * 静态结构从 `graph.cycleRegions` 深拷贝派生（回边/边界边/重置集随帧冻结）；
 * resume 重建 = `initCycleRegions(graph)` 后由 `_rebuildCycleRuntime` 按 journal 事件回填。
 * 无环图返回空数组（flow 面恒空——所有 cycle 代码路径自然 no-op）。
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @returns {Array<Record<string, any>>}
 */
export function initCycleRegions(graph) {
  const regions = Array.isArray(graph?.cycleRegions) ? graph.cycleRegions : []
  return regions.map((region) => ({
    regionId: region.regionId,
    nodes: new Set(region.nodes),
    nodeIds: [...region.nodes],
    entryId: region.entryId,
    backEdge: region.backEdge,
    backEdgeKey: edgeKey(region.backEdge),
    boundaryEdges: region.boundaryEdges.map((edge) => ({ from: edge.from, to: edge.to, ...(edge.when !== undefined ? { when: edge.when } : {}) })),
    boundaryEdgeKeys: new Set(region.boundaryEdges.map((edge) => edgeKey(edge))),
    innerEdges: region.innerEdges.map((edge) => ({ from: edge.from, to: edge.to })),
    /** @type {'active' | 'exited'} */
    status: 'active',
    /** 已重臂次数（=回边被走次数；上限 = backEdge.maxTraversals）。 */
    traversals: 0,
    /** 最近一次轮次号（cycle/rearm 落账的 iteration）。 */
    iteration: 0,
    /** 回边源节点 settle 后的相位决定（null = 本轮回边尚未求值）：{selected, reason?}。 */
    pendingDecision: null,
  }))
}

/**
 * 计算"必须跳过的节点"与"当前就绪节点"（纯函数；不修改入参）。
 *
 * 跳过级联说明：节点被判定 skipped 后，其出边在模拟副本中标记 not_taken，
 * 继续扫描直到不动点（因此一次调用即可得到完整跳过集合）。
 *
 * PR-04（D-14）：可选 `heldEdgeKeys` = 活跃 cycle 域协议持有的边键集合（回边 + 边界边）——
 * 跳过级联的**模拟层**不得把这些边置 not_taken（模拟里保持 PENDING → 下游既不就绪也不跳过，
 * 边的最终求值归域出口协议 _exitRegion）；不传时行为与既有调用逐字节一致。
 *
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @param {Map<string, any>} nodeStates
 * @param {Map<string, string>} edgeStates
 * @param {Set<string>} [heldEdgeKeys]
 * @returns {{ skips: string[], readyIds: string[] }}
 */
export function computeResolution(graph, nodeStates, edgeStates, heldEdgeKeys) {
  /** @type {Map<string, string>} */
  const simulatedEdges = new Map(edgeStates)
  /** @type {Set<string>} */
  const skipSet = new Set()

  for (;;) {
    let changed = false
    for (const node of graph.nodes) {
      const state = nodeStates.get(node.id)
      if (!state || state.status !== NODE_STATUS.PENDING) continue
      if (skipSet.has(node.id)) continue
      const incoming = graph.inEdges.get(node.id) ?? []
      if (incoming.length === 0) continue // 唯一起点（start），必然就绪
      const resolved = incoming.every((edge) => simulatedEdges.get(edgeKey(edge)) !== EDGE_STATUS.PENDING)
      if (!resolved) continue
      const taken = incoming.filter((edge) => simulatedEdges.get(edgeKey(edge)) === EDGE_STATUS.TAKEN)
      const mustSkip =
        node.type === 'join' ? taken.length < incoming.length : taken.length === 0
      if (mustSkip) {
        skipSet.add(node.id)
        for (const edge of graph.outEdges.get(node.id) ?? []) {
          // PR-04（D-14）：cycle 协议持有的边在模拟层保持 PENDING（不因源节点跳过而过早定型）。
          if (heldEdgeKeys !== undefined && heldEdgeKeys.has(edgeKey(edge))) continue
          simulatedEdges.set(edgeKey(edge), EDGE_STATUS.NOT_TAKEN)
        }
        changed = true
      }
    }
    if (!changed) break
  }

  /** @type {string[]} */
  const readyIds = []
  for (const node of [...graph.nodes].sort(compareNodes)) {
    const state = nodeStates.get(node.id)
    if (!state || state.status !== NODE_STATUS.PENDING) continue
    if (skipSet.has(node.id)) continue
    const incoming = graph.inEdges.get(node.id) ?? []
    const resolved = incoming.every((edge) => simulatedEdges.get(edgeKey(edge)) !== EDGE_STATUS.PENDING)
    if (!resolved) continue
    readyIds.push(node.id)
  }

  return { skips: graph.nodes.filter((node) => skipSet.has(node.id)).map((node) => node.id), readyIds }
}

/**
 * 终态判定（succeeded / failed / skipped）。
 * @param {string} status
 * @returns {boolean}
 */
export function isTerminal(status) {
  return status === NODE_STATUS.SUCCEEDED || status === NODE_STATUS.FAILED || status === NODE_STATUS.SKIPPED
}

// ===================== M1/T9（ADR-010 / §18-D6）：并发调度的纯函数 =====================

/**
 * 稳定拓扑序 rank（ADR-010 规则 1）：`rank = 稳定拓扑序下标 + 1`（1-based）。
 * 1-based 的原因：整 run 级事件固定 `rank=0`（`RUN_LEVEL_RANK`），节点 rank 不能与 run 级冲突。
 * 同层候选按既有 `compareNodes`（定义顺序 → id 字典序）排序，因此 rank 只由图结构决定（确定性）。
 *
 * @param {{ nodes: Array<any>, topologicalOrder: string[] }} graph
 * @returns {Map<string, number>}
 */
export function topoRank(graph) {
  /** @type {Map<string, number>} */
  const ranks = new Map()
  const order = Array.isArray(graph?.topologicalOrder) ? graph.topologicalOrder : []
  order.forEach((nodeId, index) => ranks.set(nodeId, index + 1))
  return ranks
}

/**
 * 计算每个节点的后代集合（严格下游，含传递闭包）。图 ≤ `maxNodes`(≤64) → O(V·E) 可接受。
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @returns {Map<string, Set<string>>}
 */
export function descendantsOf(graph) {
  /** @type {Map<string, Set<string>>} */
  const descendants = new Map()
  const ids = [...(graph?.nodeById?.keys?.() ?? [])]
  for (const id of ids) {
    /** @type {Set<string>} */
    const reachable = new Set()
    /** @type {string[]} */
    const stack = [...(graph.outEdges.get(id) ?? []).map((edge) => edge.to)]
    while (stack.length > 0) {
      const current = /** @type {string} */ (stack.pop())
      if (reachable.has(current)) continue
      reachable.add(current)
      for (const edge of graph.outEdges.get(current) ?? []) {
        if (!reachable.has(edge.to)) stack.push(edge.to)
      }
    }
    descendants.set(id, reachable)
  }
  return descendants
}

/**
 * 两个节点之间是否存在拓扑先后（任一方向可达）。
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @param {string} leftId
 * @param {string} rightId
 * @param {Map<string, Set<string>>} [descendants] 预计算的后代集合（多次调用时复用）
 * @returns {boolean}
 */
export function isTopologicallyOrdered(graph, leftId, rightId, descendants) {
  const table = descendants ?? descendantsOf(graph)
  return table.get(leftId)?.has(rightId) === true || table.get(rightId)?.has(leftId) === true
}

/**
 * "并行兄弟"判定（ADR-010 规则 4）：两者之间**不存在拓扑先后**的节点对。
 *
 * 口径说明（实现记录，evidence 登记）：拓扑不可比只说明可同时处于就绪态，是"可能重叠"的保守超集
 * （条件互斥的分支、同一 join 之后分叉的兄弟也会被纳入）；写集不相交是**结构硬约束**，
 * 宁严勿松（漏判会导致并行提交顺序影响变量池，破坏确定性承诺）。
 *
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @param {Map<string, Set<string>>} [descendants]
 * @returns {Array<[string, string]>} 稳定顺序（按 compareNodes）的节点对
 */
export function parallelSiblings(graph, descendants) {
  const table = descendants ?? descendantsOf(graph)
  const nodes = [...(graph?.nodes ?? [])].sort(compareNodes)
  /** @type {Array<[string, string]>} */
  const pairs = []
  for (let left = 0; left < nodes.length; left += 1) {
    for (let right = left + 1; right < nodes.length; right += 1) {
      const leftId = nodes[left].id
      const rightId = nodes[right].id
      if (table.get(leftId)?.has(rightId) === true) continue
      if (table.get(rightId)?.has(leftId) === true) continue
      pairs.push([leftId, rightId])
    }
  }
  return pairs
}

/**
 * 节点输出写集（ADR-010 规则 4）：`io.setVariables` 键 + judge 的 `config.fallbackVar`
 * + code 节点的 `config.set` 目标（前瞻登记；当前引擎不消费 `config.set`）。
 *
 * 注：docs/04 风格 DSL 的 `output.var` 已在 `adaptLegacyFlow()` 归一进 `io.setVariables`，
 * judge 成功路径的判定变量同样经 `io.setVariables` 落账，因此这里覆盖了全部真实写目标。
 *
 * @param {any} node
 * @returns {string[]} 去重排序后的写键
 */
export function nodeWriteSet(node) {
  /** @type {Set<string>} */
  const keys = new Set()
  if (isPlainObject(node?.io?.setVariables)) {
    for (const name of Object.keys(node.io.setVariables)) keys.add(name)
  }
  if (node?.type === 'judge' && typeof node?.config?.fallbackVar === 'string' && node.config.fallbackVar !== '') {
    keys.add(node.config.fallbackVar)
  }
  if (node?.type === 'code' && isPlainObject(node?.config?.set)) {
    for (const name of Object.keys(node.config.set)) keys.add(name)
  }
  return [...keys].sort()
}

/**
 * 写集冲突检测（A52；编译期 G14 硬约束）：任一对并行兄弟的输出写集必须两两不相交。
 *
 * @param {ReturnType<typeof analyzeFlow>} graph
 * @param {{ concurrency?: number }} [options] 有效并发度（≤1 时跳过——串行语义无写序竞争）
 * @returns {Array<{ code: string, path: string, message: string, nodeIds: [string, string], key: string }>}
 */
export function findWriteConflicts(graph, options = {}) {
  const concurrency = options.concurrency ?? 1
  if (!(concurrency > 1)) return []
  const descendants = descendantsOf(graph)
  /** @type {Map<string, string[]>} */
  const writeSets = new Map()
  for (const node of graph?.nodes ?? []) writeSets.set(node.id, nodeWriteSet(node))
  /** @type {Array<{ code: string, path: string, message: string, nodeIds: [string, string], key: string }>} */
  const violations = []
  for (const [leftId, rightId] of parallelSiblings(graph, descendants)) {
    const leftSet = writeSets.get(leftId) ?? []
    const rightSet = writeSets.get(rightId) ?? []
    if (leftSet.length === 0 || rightSet.length === 0) continue
    const rightLookup = new Set(rightSet)
    for (const key of leftSet) {
      if (!rightLookup.has(key)) continue
      const leftNode = graph.nodeById.get(leftId)
      const rightNode = graph.nodeById.get(rightId)
      violations.push({
        code: 'CONCURRENCY_WRITE_CONFLICT',
        path: `nodes[${leftNode?.index ?? leftId}].io.setVariables.${key}`,
        message:
          `并行兄弟节点 "${leftId}" 与 "${rightId}" 同时写变量 "${key}"（并发度 ${concurrency} > 1）；` +
          `并行分支写集必须两两不相交——要写同一变量请经 join.compute / 下游节点串行完成`,
        nodeIds: [leftId, rightId],
        key,
      })
    }
  }
  return violations
}
