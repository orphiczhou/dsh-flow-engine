/**
 * URE/P1 · T-U07a：子计划（subplan）编译期校验（docs/19 §4.2 L87 T-U07 第一段；`docs/16` U-R01b；
 * `docs/18` §9 DSL 草案 / §4 share 语义；`docs/04` §5.5 CR 注记⑥）。
 *
 * 用例映射（任务书 T-U07a + 复核小补丁 A/B/D）：
 *   正例：declared 子计划 dag 面编译通过 / 嵌套两层（+ 深度 3 边界·孙层物化·hash 区分）/ combine:'child' /
 *         onChildFailed:'degrade' / 子计划模板 {{parent.x}} / share 规范化（均分与显式混用）/
 *         规范化前后 flowHash 稳定（幂等）/ 同名 shadow warning·子层优先（S-01）/ 未知 id 双侧不存在放行（S-01 口径一致）；
 *   负例：flow 面 config.subplan（CONFIG_UNKNOWN_KEY）/ mode adaptive / mode mixed / combine merge /
 *         share 越界·NaN / nodes 空 / 子计划节点 id 重复（子层违规上浮）/ 子层 HOST_APPROVAL /
 *         无 subplan 却写 outputPolicy·onChildFailed / 根计划 {{parent.x}} / subplan 未知键 /
 *         嵌套深度 4 / 根总量 maxNodes 超限（嵌套计入）/ 子层模板引用祖先层节点（S-01）/
 *         S-10 缺口族（mode 缺省·null / subplan null·数组 / nodes 非数组 / share true·"0.5" /
 *         __proto__·constructor / outputPolicy 未知键）/ S-09 子层预算同源自检。
 *
 * 隔离口径：新键 `subplan` / `outputPolicy` / `onChildFailed` 只对 `engineFace:"dag"` 的 session
 * 节点开放；`flow_*` 面保持 M1 行为（CONFIG_UNKNOWN_KEY）；无 subplan 的 DSL 在两面产物逐字节一致。
 * 本任务只做编译期校验与规范化（引擎递归执行归 T-U07b）。
 *
 * 口径注记（S-01/S-10）：
 *   - 子层模板引用「本层 id 之外的祖先层 id」→ 拒；两处都不是 → 放行（与根层「模板里未知 nodes.* 不做
 *     编译期解析」口径一致，不顺手加严）；
 *   - 子层节点与祖先层同名 → warning（SUBPLAN_NODE_ID_SHADOWS_ANCESTOR；子层 start/end 与根同名属
 *     天然形态，恒伴随该提示，非错误）；
 *   - prompt 模板 {{vars.*}} 不做编译期静态校验（M1 宽容渲染：运行期未解析 → 空串；fail-closed 只对
 *     @vars 表达式——见负例 25 与正例 6c 口径锁定）。
 */

import test from 'node:test'
import assert from 'node:assert/strict'

import { compile, validateFlowDefinition } from '../index.js'
import {
  SUBPLAN_COMBINE_DEFAULT,
  SUBPLAN_COMBINE_VALUES,
  SUBPLAN_KEYS,
  SUBPLAN_MAX_STATIC_DEPTH,
  SUBPLAN_MODES_P1,
  SUBPLAN_ON_CHILD_FAILED_DEFAULT,
  SUBPLAN_ON_CHILD_FAILED_VALUES,
  normalizeSubplanShare,
} from '../src/schema.js'
import { hashFlow } from '../src/journal.js'
import { flowDef, sessionNode } from './m1-helpers.mjs'

const t = (name, fn) => test(name, { timeout: 60_000 }, fn)

const violationsOf = (err) => err.details?.errors ?? err.details?.violations ?? []

/** start → nodes… → end 的链式边。 */
const chainEdges = (ids) => ids.slice(0, -1).map((id, i) => ({ from: id, to: ids[i + 1] }))

/** 最小合法子计划（自身含 start/end——走同一套 validateFlowDefinition，图形语义完整）。 */
function childPlan({ id = 'w', prompt = `write {{parent.outline}}`, setVariables, extraConfig = {}, extra = {} } = {}) {
  const nodes = [
    { id: 'start', type: 'start', title: 'start' },
    sessionNode(id, { config: { prompt, ...extraConfig } }),
    { id: 'end', type: 'end', title: 'end' },
  ]
  if (setVariables !== undefined) nodes[1].io.setVariables = setVariables
  return {
    mode: 'declared',
    nodes,
    edges: chainEdges(['start', id, 'end']),
    ...extra,
  }
}

/** 根计划：start → lead(session, subplan) → end。 */
function rootPlan({ id = 'ure-subplan-flow', subplan = childPlan(), config = {}, extra = {} } = {}) {
  return flowDef({
    id,
    variables: { topic: 'draft' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan, ...config } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'lead', 'end']),
    ...extra,
  })
}

const compileDag = (def) => validateFlowDefinition(def, { engineFace: 'dag' })

/** N 层嵌套子计划（depth=N）：最深一层是叶子子计划。 */
function nestedPlan(depth) {
  let plan = childPlan({ id: 'leaf' })
  for (let i = 1; i < depth; i++) {
    plan = {
      mode: 'declared',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode(`n${i}`, { config: { subplan: plan } }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: chainEdges(['start', `n${i}`, 'end']),
    }
  }
  return plan
}

// ————————————————————————————— 正例 —————————————————————————————

t('正例 1：declared 子计划在 dag 面编译通过——subplan 物化 {mode,share,nodes,edges}，outputPolicy/onChildFailed 缺省物化（own/fail），子节点走同一套规范化', () => {
  const { flow } = compileDag(rootPlan())
  const lead = flow.nodes.find((n) => n.id === 'lead')
  assert.equal(lead.config.subplan.mode, 'declared')
  assert.equal(lead.config.subplan.nodes.length, 3)
  assert.equal(lead.config.subplan.edges.length, 2)
  // share 未声明 → 均分物化（单子 = 1）
  assert.equal(lead.config.subplan.share, 1)
  // 缺省物化进 DSL（引擎运行期零缺省推断）
  assert.deepEqual(lead.config.outputPolicy, { combine: SUBPLAN_COMBINE_DEFAULT })
  assert.equal(lead.config.onChildFailed, SUBPLAN_ON_CHILD_FAILED_DEFAULT)
  // 子节点同走规范化（同一套 validateFlowDefinition）：executor/retry/timeoutMs 物化、index 重排
  const child = lead.config.subplan.nodes.find((n) => n.id === 'w')
  assert.equal(child.config.executor, 'default')
  assert.deepEqual(child.config.retry, { max: 0, backoffMs: 0 })
  assert.equal(child.index, 1)
})

t('正例 2：嵌套两层编译通过——外层与内层子计划各自物化，{{parent.*}} 在两层都合法', () => {
  const inner = childPlan({ id: 'inner', prompt: 'inner sees {{parent.summary}}' })
  const outer = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('outer', { config: { subplan: inner } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'outer', 'end']),
  }
  const { flow } = compileDag(rootPlan({ subplan: outer }))
  const outerNode = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'outer')
  assert.ok(outerNode.config.subplan.nodes.some((n) => n.config.prompt === 'inner sees {{parent.summary}}'))
  assert.equal(outerNode.config.subplan.mode, 'declared')
})

t('正例 3：深度恰为上限 3 时通过（SUBPLAN_MAX_STATIC_DEPTH=3，U-D05）——孙层/曾孙层真实物化；深度 2 与深度 3 的 flowHash 不同（S-10 加强：防“深层被吞”假绿）', () => {
  assert.equal(SUBPLAN_MAX_STATIC_DEPTH, 3)
  const { flow } = compileDag(rootPlan({ subplan: nestedPlan(3) }))
  // nestedPlan(3)：lead.subplan=[start,n2,end]（depth1）；n2.subplan=[start,n1,end]（depth2=孙层）；
  // n1.subplan=[start,leaf,end]（depth3=上限层）——逐层断言真实物化，而非只数节点数。
  const depth1 = flow.nodes.find((n) => n.id === 'lead').config.subplan
  const n2 = depth1.nodes.find((n) => n.id === 'n2')
  assert.ok(n2?.config.subplan, '孙层（depth2）应物化')
  const n1 = n2.config.subplan.nodes.find((n) => n.id === 'n1')
  assert.ok(n1?.config.subplan, '上限层（depth3）应物化')
  const leaf = n1.config.subplan.nodes.find((n) => n.id === 'leaf')
  assert.equal(leaf?.config.prompt, 'write {{parent.outline}}')
  assert.equal(n1.config.subplan.nodes.length, 3)
  // 深度 2 与深度 3 的 flowHash 不同（物化产物区分层级）
  const hash3 = hashFlow(flow)
  const hash2 = hashFlow(compileDag(rootPlan({ subplan: nestedPlan(2) })).flow)
  assert.notEqual(hash3, hash2)
})

t('正例 4：outputPolicy.combine:"child" 通过（own/child 闭集；merge 归负例）', () => {
  const { flow } = compileDag(rootPlan({ config: { outputPolicy: { combine: 'child' } } }))
  assert.deepEqual(flow.nodes.find((n) => n.id === 'lead').config.outputPolicy, { combine: 'child' })
  assert.deepEqual([...SUBPLAN_COMBINE_VALUES], ['own', 'child'])
})

t('正例 5：onChildFailed:"degrade" 通过（fail/degrade/ask 闭集，缺省 fail=U-R01b）', () => {
  const { flow } = compileDag(rootPlan({ config: { onChildFailed: 'degrade' } }))
  assert.equal(flow.nodes.find((n) => n.id === 'lead').config.onChildFailed, 'degrade')
  assert.deepEqual([...SUBPLAN_ON_CHILD_FAILED_VALUES], ['fail', 'degrade', 'ask'])
  assert.equal(SUBPLAN_ON_CHILD_FAILED_DEFAULT, 'fail')
})

t('正例 6：子计划模板 {{parent.x}} 通过，且子层 @vars 可引用根 variables（跨层同一变量池）', () => {
  const subplan = childPlan({ prompt: 'topic=@vars.topic parent={{parent.outline}}' })
  const { flow } = compileDag(rootPlan({ subplan }))
  const child = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'w')
  assert.equal(child.config.prompt, 'topic=@vars.topic parent={{parent.outline}}')
})

t('正例 6b：子层 @vars 也可引用本 run 任意层的 io.setVariables 写变量（预收集进跨层池）', () => {
  const subplan = childPlan({ prompt: 'use @vars.summary' })
  const def = flowDef({
    id: 'ure-subplan-pool',
    variables: {},
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('pre', {
        config: { prompt: 'pre' },
        io: { inputs: {}, outputs: { out: '@result' }, setVariables: { summary: '@result' } },
      }),
      sessionNode('lead', { config: { subplan } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'pre', 'lead', 'end']),
  })
  const { flow } = compileDag(def)
  const child = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'w')
  // S-10 加强：子层 prompt 原文逐字保留（规范化不动模板原文，渲染归 T-U07b）
  assert.equal(child.config.prompt, 'use @vars.summary')
  assert.ok(flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.length === 3)
})

t('正例 6c（S-10 口径锁定）：子层 prompt 模板 {{vars.*}} 不做编译期静态校验——M1 宽容渲染口径（运行期未解析 → 空串），fail-closed 只对 @vars 表达式（负例 25）。本例锁定该口径，防 T-U07b 前被静默加严；@vars 路径的负例见负例 25。', () => {
  const subplan = childPlan({ prompt: 'value=[{{vars.nosuch}}] kept' })
  const { flow, warnings } = compileDag(rootPlan({ subplan }))
  const child = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'w')
  assert.equal(child.config.prompt, 'value=[{{vars.nosuch}}] kept')
  // 无 E_FLOW_VAR_UNKNOWN 类编译期报错（编译成功即断言）；warnings 只含同名 shadow 提示（start/end 天然同名），无变量类告警
  assert.ok(warnings.every((w) => w.startsWith('SUBPLAN_NODE_ID_SHADOWS_ANCESTOR')))
})

t('正例 7：share 规范化——缺省与显式值混用（3 兄弟：0.8/3、0.8/3、0.25；★ D-e 落点=normalizeSubplanShare；E2E-FIX-5 缺省改 (1−0.2)/N）', () => {
  const mk = (id) => sessionNode(id, { config: { subplan: childPlan({ id: 'w' }) } })
  const def = flowDef({
    id: 'ure-subplan-share',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      mk('a'),
      mk('b'),
      mk('c'),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'a', 'b', 'c', 'end']),
  })
  // c 显式声明 share（config.subplan 内；config 顶层无 share 键）
  def.nodes.find((n) => n.id === 'c').config.subplan.share = 0.25
  const { flow } = compileDag(def)
  const shares = ['a', 'b', 'c'].map((id) => flow.nodes.find((n) => n.id === id).config.subplan.share)
  // E2E-FIX-5（原值 → 新值：缺省均分 1/3 → (1−0.2)/3；显式 0.25 不变）
  assert.deepEqual(shares, [0.8 / 3, 0.8 / 3, 0.25])
  // 单元面：normalizeSubplanShare 纯函数（缺省 (1−0.2)/N / 独子 1 / 显式 / 非法值 fail-closed）
  assert.deepEqual(normalizeSubplanShare(undefined, 3), { share: 0.8 / 3, defaulted: true })
  assert.deepEqual(normalizeSubplanShare(undefined, 1), { share: 1, defaulted: true })
  assert.deepEqual(normalizeSubplanShare(0.25, 3), { share: 0.25, defaulted: false })
  for (const bad of [0, -1, 1.5, NaN, Infinity, 'half', null]) {
    assert.throws(() => normalizeSubplanShare(bad, 2), (err) => err.code === 'E_SUBPLAN_INVALID')
  }
})

t('正例 8：规范化前后 flowHash 稳定——同一 DSL 两次编译 deepEqual + hash 相等；编译产物再编译幂等（同 hash）', () => {
  const def = rootPlan()
  const first = compileDag(def)
  const second = compileDag(def)
  assert.deepEqual(first.flow, second.flow)
  assert.equal(hashFlow(first.flow), hashFlow(second.flow))
  // 幂等：规范化产物本身再走一次校验（share/缺省已物化）→ 产物不变
  const refed = compileDag(first.flow)
  assert.equal(hashFlow(refed.flow), hashFlow(first.flow))
})

t('正例 9：无 subplan 的 DSL 在 flow/dag 两面产物逐字节一致（flow 面零变化；M1 基线对拍稳定性）', () => {
  const def = flowDef({
    id: 'ure-subplan-plain',
    variables: { topic: 'draft' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('s', { config: { prompt: 'hi @vars.topic' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 's', 'end']),
  })
  const asFlow = validateFlowDefinition(def)
  const asDag = validateFlowDefinition(def, { engineFace: 'dag' })
  assert.equal(hashFlow(asFlow.flow), hashFlow(asDag.flow))
})

t('正例 10（S-01）：子层节点与父层同名 → 编译通过 + warning SUBPLAN_NODE_ID_SHADOWS_ANCESTOR（写明两层路径与子层优先）；同名时子层模板 {{nodes.<同名>.*}} 通过（子层优先解析）', () => {
  const subplan = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('pre', { config: { prompt: 'same name: {{nodes.pre.output}} ok' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'pre', 'end']),
  }
  const def = flowDef({
    id: 'ure-subplan-shadow',
    variables: { topic: 'draft' },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('pre', { config: { prompt: 'root layer pre' } }),
      sessionNode('lead', { config: { subplan } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'pre', 'lead', 'end']),
  })
  const { flow, warnings } = compileDag(def)
  // 同名提示：'pre' 命中（子层 start/end 与根同名属天然形态，也命中，非错误）
  const shadow = warnings.filter((w) => w.includes('SUBPLAN_NODE_ID_SHADOWS_ANCESTOR'))
  assert.ok(shadow.some((w) => w.includes('"pre"')), `应有 pre 的 shadow 提示：${JSON.stringify(warnings)}`)
  assert.ok(shadow.some((w) => w.includes('子计划层 <flow>#lead/config.subplan')), `提示应写明子计划层路径：${JSON.stringify(warnings)}`)
  assert.ok(shadow.every((w) => w.includes('子层优先')), `提示应写明解析口径：${JSON.stringify(warnings)}`)
  // 同名时子层模板引用同名 id → 通过（本层 id 命中即放行——子层优先）
  const childPre = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'pre')
  assert.equal(childPre.config.prompt, 'same name: {{nodes.pre.output}} ok')
  // 对照：根层同名节点自身模板 {{nodes.pre.*}}（本层命中）也通过
  assert.equal(flow.nodes.find((n) => n.id === 'pre').config.prompt, 'root layer pre')
})

t('正例 11（S-01 口径一致）：子层模板引用「本层与祖先层都不存在」的节点 id → 放行（与根层一致：模板里未知 nodes.* 不做编译期解析，不顺手加严）', () => {
  const subplan = childPlan({ prompt: 'ghost {{nodes.ghost.output}} ignored' })
  const { flow } = compileDag(rootPlan({ subplan }))
  const child = flow.nodes.find((n) => n.id === 'lead').config.subplan.nodes.find((n) => n.id === 'w')
  assert.equal(child.config.prompt, 'ghost {{nodes.ghost.output}} ignored')
})

// ————————————————————————————— 负例 —————————————————————————————

t('负例 10：flow 面 config.subplan → E_DSL_INVALID CONFIG_UNKNOWN_KEY（validateFlowDefinition 与 compile 双入口；M1 行为零变化）', () => {
  const def = rootPlan()
  assert.throws(() => validateFlowDefinition(def), (err) => {
    assert.equal(err.code, 'E_DSL_INVALID')
    const hits = violationsOf(err).filter((v) => v.code === 'CONFIG_UNKNOWN_KEY' && /config\.subplan$/.test(v.path))
    assert.equal(hits.length, 1)
    assert.equal(hits[0].nodeId, 'lead')
    return true
  })
  const outcome = compile(def)
  assert.equal(outcome.ok, false)
  assert.ok(outcome.violations.some((v) => v.code === 'CONFIG_UNKNOWN_KEY' && /config\.subplan$/.test(v.path)))
  // outputPolicy / onChildFailed 同口径（flow 面 → CONFIG_UNKNOWN_KEY）
  assert.throws(
    () => validateFlowDefinition(rootPlan({ config: { outputPolicy: { combine: 'own' }, onChildFailed: 'fail' }, subplan: undefined })),
    (err) => err.code === 'E_DSL_INVALID' && violationsOf(err).some((v) => v.code === 'CONFIG_UNKNOWN_KEY' && /config\.outputPolicy$/.test(v.path)),
  )
})

t('负例 11：mode:"adaptive" 携带静态 nodes → E_SUBPLAN_INVALID SUBPLAN_ADAPTIVE_STATIC_FIELD（D-08）', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: childPlan({ extra: { mode: 'adaptive' } }) })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_ADAPTIVE_STATIC_FIELD')
    assert.ok(hit, `应有 SUBPLAN_ADAPTIVE_STATIC_FIELD：${JSON.stringify(violationsOf(err).map((v) => v.code))}`)
    assert.ok(/config\.subplan\.nodes$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    assert.ok(hit.message.includes('运行期由 dag_subplan_run 声明'))
    return true
  })
})

t('负例 12：mode:"mixed" → E_SUBPLAN_INVALID SUBPLAN_MODE_UNSUPPORTED（S-10 加强：path/消息断言钉死「P1 只交付 declared」）', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: childPlan({ extra: { mode: 'mixed' } }) })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_MODE_UNSUPPORTED')
    assert.ok(hit, `应有 SUBPLAN_MODE_UNSUPPORTED：${JSON.stringify(violationsOf(err).map((v) => v.code))}`)
    assert.ok(/nodes\[1\]\.config\.subplan\.mode$/.test(hit.path), `path 应定位 owner 子计划：${hit.path}`)
    assert.equal(hit.nodeId, 'lead')
    assert.ok(hit.message.includes('P1 只交付 declared'), `消息应含口径：${hit.message}`)
    return true
  })
})

t('负例 13：outputPolicy.combine:"merge" → E_SUBPLAN_INVALID OUTPUT_POLICY_COMBINE_UNKNOWN（merge(expr) 后置 P2+，P1 不交付）', () => {
  assert.throws(() => compileDag(rootPlan({ config: { outputPolicy: { combine: 'merge' } } })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'OUTPUT_POLICY_COMBINE_UNKNOWN')
    assert.ok(/config\.outputPolicy\.combine$/.test(hit.path))
    assert.ok(hit.message.includes('merge'))
    assert.ok(hit.message.includes('P2'))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
})

t('负例 14：share 越界（1.5）与 NaN → E_SUBPLAN_INVALID SUBPLAN_SHARE_INVALID', () => {
  for (const bad of [1.5, NaN]) {
    assert.throws(() => compileDag(rootPlan({ subplan: childPlan({ extra: { share: bad } }) })), (err) => {
      assert.equal(err.code, 'E_SUBPLAN_INVALID')
      const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_SHARE_INVALID')
      assert.ok(/config\.subplan\.share$/.test(hit.path))
      assert.equal(hit.nodeId, 'lead')
      return true
    })
  }
})

t('负例 15：nodes 为空数组 → E_SUBPLAN_INVALID SUBPLAN_NODES_EMPTY', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: { mode: 'declared', nodes: [], edges: [] } })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_NODES_EMPTY')
    assert.ok(/config\.subplan\.nodes$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
})

t('负例 16：子计划内节点 id 重复 → 子层 E_FLOW_DUP_NODE_ID 上浮（topCode=E_SUBPLAN_INVALID，path 定位到 owner+子节点）', () => {
  const dup = childPlan()
  dup.nodes.push(sessionNode('w')) // 与子层 'w' 重复
  assert.throws(() => compileDag(rootPlan({ subplan: dup })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'E_FLOW_DUP_NODE_ID')
    assert.ok(/config\.subplan\.nodes\[3\]\.id$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
})

t('负例 17：子层 human_gate 声明 evidenceClassRequired:"HOST_APPROVAL" → E_SUBPLAN_INVALID SUBPLAN_HOST_APPROVAL_NON_ROOT（只有根计划可声明）', () => {
  const gate = { id: 'g', type: 'human_gate', title: 'g', config: { prompt: 'approve?' } }
  const subplan = {
    mode: 'declared',
    nodes: [{ id: 'start', type: 'start', title: 'start' }, { ...gate, config: { prompt: 'approve?', evidenceClassRequired: 'HOST_APPROVAL' } }, { id: 'end', type: 'end', title: 'end' }],
    edges: chainEdges(['start', 'g', 'end']),
  }
  assert.throws(() => compileDag(rootPlan({ subplan })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_HOST_APPROVAL_NON_ROOT')
    assert.ok(/config\.subplan\.nodes\[1\]\.config\.evidenceClassRequired$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
  // 对照：AUTHENTICATED_BROWSER 子层允许
  const subplanOk = {
    ...subplan,
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      { ...gate, config: { prompt: 'approve?', evidenceClassRequired: 'AUTHENTICATED_BROWSER' } },
      { id: 'end', type: 'end', title: 'end' },
    ],
  }
  assert.ok(compileDag(rootPlan({ subplan: subplanOk })).flow.nodes.length === 3)
})

t('负例 18：无 subplan 却写 outputPolicy / onChildFailed → E_SUBPLAN_INVALID SUBPLAN_ORPHAN_POLICY', () => {
  // 不用 rootPlan：其解构缺省 subplan=childPlan() 对显式 undefined 也会生效，无法构造「真正无 subplan」的 lead。
  const plainRoot = (config) =>
    flowDef({
      id: 'ure-subplan-orphan',
      nodes: [
        { id: 'start', type: 'start', title: 'start' },
        sessionNode('lead', { config }),
        { id: 'end', type: 'end', title: 'end' },
      ],
      edges: chainEdges(['start', 'lead', 'end']),
    })
  assert.throws(() => compileDag(plainRoot({ outputPolicy: { combine: 'own' } })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_ORPHAN_POLICY')
    assert.ok(/config\.outputPolicy$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
  assert.throws(() => compileDag(plainRoot({ onChildFailed: 'ask' })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_ORPHAN_POLICY')
    assert.ok(/config\.onChildFailed$/.test(hit.path))
    return true
  })
})

t('负例 19：根计划节点模板 {{parent.x}} → E_DSL_INVALID PARENT_REF_NO_PARENT（无父可取；{{parent.*}} 只在子计划层有效）', () => {
  const def = flowDef({
    id: 'ure-subplan-root-parent',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { prompt: 'read {{parent.thing}} now' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'lead', 'end']),
  })
  assert.throws(() => compileDag(def), (err) => {
    assert.equal(err.code, 'E_DSL_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'PARENT_REF_NO_PARENT')
    assert.ok(/nodes\[1\]\.config\.prompt$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
  // 对照：子计划层同模板合法（正例 6 已覆盖深度 1，这里再钉一条——同一字符串只在子层合法）
  assert.ok(compileDag(rootPlan()).flow.nodes.length === 3)
})

t('负例 20：subplan 内未知键 → E_SUBPLAN_INVALID SUBPLAN_UNKNOWN_KEY（草案其余键显式拒绝、不静默忽略）', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: childPlan({ extra: { adaptivePlan: { hints: [] } } }) })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_UNKNOWN_KEY')
    assert.ok(/config\.subplan\.adaptivePlan$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
  assert.deepEqual([...SUBPLAN_KEYS], ['mode', 'share', 'nodes', 'edges'])
  assert.deepEqual([...SUBPLAN_MODES_P1], ['declared'])
})

t('负例 21：嵌套深度 4 → E_SUBPLAN_INVALID SUBPLAN_DEPTH_EXCEEDED（上限=3，U-D05）', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: nestedPlan(4) })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_DEPTH_EXCEEDED')
    assert.ok(hit.path.includes('config.subplan'))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
})

t('负例 22：根总量 maxNodes 超限（根 30 + 嵌套 3 = 33 > 32）→ E_FLOW_BUDGET_NODES，消息含嵌套计数；根 29 + 嵌套 3 = 32 恰达上限放行（对照）', () => {
  const subplan = childPlan()
  const nodes = [{ id: 'start', type: 'start', title: 'start' }]
  for (let i = 1; i <= 27; i++) nodes.push(sessionNode(`r${i}`))
  nodes.push(sessionNode('lead', { config: { subplan } }))
  nodes.push({ id: 'end', type: 'end', title: 'end' })
  const edges = chainEdges(nodes.map((n) => n.id))
  const def = flowDef({ id: 'ure-subplan-budget', nodes, edges, budgets: { maxNodes: 32 } })
  assert.throws(() => compileDag(def), (err) => {
    assert.equal(err.code, 'E_FLOW_BUDGET_NODES')
    const hit = violationsOf(err).find((v) => v.code === 'E_FLOW_BUDGET_NODES')
    assert.ok(hit.message.includes('33'), `消息应含总量 33：${hit.message}`)
    assert.ok(hit.message.includes('嵌套子计划 3'), `消息应含嵌套计数：${hit.message}`)
    return true
  })
  // 对照：根 29 + 嵌套 3 = 32 恰达 maxNodes=32 放行（=上限不算超；本用例显式声明 maxNodes=32。2026-12-15 D-07：HB-7 硬帽 32→64，声明 32 合法依旧）
  const nodes2 = [{ id: 'start', type: 'start', title: 'start' }]
  for (let i = 1; i <= 26; i++) nodes2.push(sessionNode(`r${i}`))
  nodes2.push(sessionNode('lead', { config: { subplan } }))
  nodes2.push({ id: 'end', type: 'end', title: 'end' })
  assert.equal(
    compileDag(flowDef({ id: 'ure-subplan-budget-ok', nodes: nodes2, edges: chainEdges(nodes2.map((n) => n.id)), budgets: { maxNodes: 32 } })).flow.nodes.length,
    29,
  )
})

t('负例 23：dag 面 code 节点声明 subplan → E_SUBPLAN_INVALID SUBPLAN_NODE_TYPE_UNSUPPORTED（子计划只挂 session 节点；D-a 不新增节点类型）', () => {
  const def = flowDef({
    id: 'ure-subplan-nodetype',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      // expr 为 code 节点合法键且形状合法：确保首个（唯一）violation 是 subplan 挂错节点类型，而非既有 code 键校验
      { id: 'code', type: 'code', title: 'code', config: { expr: '1' } },
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'code', 'end']),
  })
  def.nodes[1].config.subplan = childPlan()
  assert.throws(() => compileDag(def), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_NODE_TYPE_UNSUPPORTED')
    assert.ok(/nodes\[1\]\.config\.subplan$/.test(hit.path))
    assert.equal(hit.nodeId, 'code')
    return true
  })
})

t('负例 24：subplan 非 object → E_SUBPLAN_INVALID SUBPLAN_SHAPE；edges 非数组 → SUBPLAN_SHAPE', () => {
  assert.throws(() => compileDag(rootPlan({ subplan: 'declared' })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    assert.ok(violationsOf(err).some((v) => v.code === 'SUBPLAN_SHAPE' && /config\.subplan$/.test(v.path)))
    return true
  })
  assert.throws(() => compileDag(rootPlan({ subplan: childPlan({ extra: { edges: 'w->end' } }) })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    assert.ok(violationsOf(err).some((v) => v.code === 'SUBPLAN_SHAPE' && /config\.subplan\.edges$/.test(v.path)))
    return true
  })
})

t('负例 25：子层 io 表达式引用未声明变量 → 子层 E_FLOW_VAR_UNKNOWN 上浮（跨层池只合并已声明，不放松 fail-closed；prompt 模板文本不做 @vars 静态校验）', () => {
  const subplan = childPlan()
  subplan.nodes[1].io = { inputs: { x: '@vars.nosuch' } }
  assert.throws(() => compileDag(rootPlan({ subplan })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'E_FLOW_VAR_UNKNOWN')
    assert.ok(/config\.subplan\.nodes\[1\]\.io\.inputs\.x$/.test(hit.path))
    assert.equal(hit.nodeId, 'lead')
    return true
  })
})

t('负例 26（S-01）：子层模板引用祖先层节点 → E_SUBPLAN_INVALID SUBPLAN_TEMPLATE_REF_ANCESTOR（跨层取值请用 {{parent.*}}；io 表达式 @nodes.<祖先> 已由 E_FLOW_REF_UNKNOWN 拒——模板路径对齐）', () => {
  const subplan = childPlan({ prompt: 'read {{nodes.lead.output}} now' })
  assert.throws(() => compileDag(rootPlan({ subplan })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'SUBPLAN_TEMPLATE_REF_ANCESTOR')
    assert.ok(hit, `应有 SUBPLAN_TEMPLATE_REF_ANCESTOR：${JSON.stringify(violationsOf(err).map((v) => v.code))}`)
    assert.ok(/nodes\[1\]\.config\.subplan\.nodes\[1\]\.config\.prompt$/.test(hit.path), `path 应定位 owner 子计划里的子节点：${hit.path}`)
    assert.equal(hit.nodeId, 'lead')
    assert.ok(hit.message.includes('祖先层'), `消息应含「祖先层」：${hit.message}`)
    assert.ok(hit.message.includes('"lead"'), `消息应含被引用的祖先节点 id：${hit.message}`)
    assert.ok(hit.message.includes('{{parent.*}}'), `消息应给出跨层取值替代：${hit.message}`)
    return true
  })
  // 对照：同一形态引用本层 id 放行（本层命中，子层优先）
  assert.ok(compileDag(rootPlan({ subplan: childPlan({ prompt: 'self {{nodes.w.output}} ok' }) })).flow.nodes.length === 3)
})

t('负例 27（S-10 缺口锁定）：mode 缺省/null、subplan null/数组、nodes 非数组、share true/"0.5"、__proto__ 与 constructor 未知键（零原型污染）、outputPolicy 未知键——每条 code+path 断言', () => {
  const rejects = (subplan, expect) =>
    assert.throws(() => compileDag(rootPlan({ subplan })), (err) => {
      assert.equal(err.code, 'E_SUBPLAN_INVALID')
      const hit = violationsOf(err).find((v) => v.code === expect.code)
      assert.ok(hit, `应有 ${expect.code}：${JSON.stringify(violationsOf(err).map((v) => v.code))}`)
      assert.ok(expect.pathRe.test(hit.path), `path 应匹配 ${expect.pathRe}：${hit.path}`)
      if (expect.messageIncludes !== undefined) assert.ok(hit.message.includes(expect.messageIncludes), hit.message)
      return true
    })
  // mode 缺省（JSON DSL 无 mode 键）与 mode:null
  const noMode = childPlan()
  delete noMode.mode
  rejects(noMode, { code: 'SUBPLAN_MODE_UNSUPPORTED', pathRe: /config\.subplan\.mode$/, messageIncludes: 'undefined' })
  rejects(childPlan({ extra: { mode: null } }), { code: 'SUBPLAN_MODE_UNSUPPORTED', pathRe: /config\.subplan\.mode$/, messageIncludes: 'null' })
  // subplan null / 数组（非对象形状）
  rejects(null, { code: 'SUBPLAN_SHAPE', pathRe: /config\.subplan$/ })
  rejects(['declared'], { code: 'SUBPLAN_SHAPE', pathRe: /config\.subplan$/ })
  // nodes 非数组
  rejects({ mode: 'declared', nodes: 'nope', edges: [] }, { code: 'SUBPLAN_NODES_EMPTY', pathRe: /config\.subplan\.nodes$/ })
  // share 非数值（布尔/字符串）——normalizeSubplanShare 与 scope.js allot 同谓词 fail-closed
  rejects(childPlan({ extra: { share: true } }), { code: 'SUBPLAN_SHARE_INVALID', pathRe: /config\.subplan\.share$/ })
  rejects(childPlan({ extra: { share: '0.5' } }), { code: 'SUBPLAN_SHARE_INVALID', pathRe: /config\.subplan\.share$/, messageIncludes: '"0.5"' })
  // __proto__ own key（JSON DSL 形态；JS 字面量 __proto__: 是设原型不是 own key）→ 未知键拒 + 零原型污染
  const protoSubplan = JSON.parse(`{"__proto__": {"injected": true}, ${JSON.stringify(childPlan()).slice(1)}`)
  assert.equal(Object.getPrototypeOf(protoSubplan), Object.prototype, 'JSON.parse 的 __proto__ 应是 own key 而非原型')
  rejects(protoSubplan, { code: 'SUBPLAN_UNKNOWN_KEY', pathRe: /config\.subplan\.__proto__$/ })
  assert.ok(!('injected' in {}), '不得发生原型污染（Object.prototype 未被写入）')
  assert.equal(protoSubplan.injected, undefined, 'own __proto__ 键不得经属性查找泄漏')
  // constructor own key（字面量即可构造）
  rejects({ ...childPlan(), constructor: 'x' }, { code: 'SUBPLAN_UNKNOWN_KEY', pathRe: /config\.subplan\.constructor$/ })
  // outputPolicy 未知键
  assert.throws(() => compileDag(rootPlan({ config: { outputPolicy: { combine: 'own', zzz: 1 } } })), (err) => {
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    const hit = violationsOf(err).find((v) => v.code === 'OUTPUT_POLICY_UNKNOWN_KEY')
    assert.ok(hit, `应有 OUTPUT_POLICY_UNKNOWN_KEY：${JSON.stringify(violationsOf(err).map((v) => v.code))}`)
    assert.ok(/config\.outputPolicy\.zzz$/.test(hit.path), `path 应定位未知键：${hit.path}`)
    return true
  })
})

t('负例 28（S-09 预算同源）：根 budgets.maxNodes=4 → 子层自检用根值同源触发（子层 5 节点 > 4 上浮 E_FLOW_BUDGET_NODES；修复前子层自检按当时 DEFAULT_BUDGETS=32 放过、仅根总量报错；2026-12-15 D-07 起 DEFAULT_BUDGETS.maxNodes=64）', () => {
  const subplan = {
    mode: 'declared',
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('s1', { config: { prompt: 'one' } }),
      sessionNode('s2', { config: { prompt: 'two' } }),
      sessionNode('s3', { config: { prompt: 'three' } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 's1', 's2', 's3', 'end']),
  }
  const def = flowDef({
    id: 'ure-subplan-budget-src',
    budgets: { maxNodes: 4 },
    nodes: [
      { id: 'start', type: 'start', title: 'start' },
      sessionNode('lead', { config: { subplan } }),
      { id: 'end', type: 'end', title: 'end' },
    ],
    edges: chainEdges(['start', 'lead', 'end']),
  })
  assert.throws(() => compileDag(def), (err) => {
    // 子层违规在节点循环内上浮、先于根图级检查入 errors → 顶层码 E_SUBPLAN_INVALID
    assert.equal(err.code, 'E_SUBPLAN_INVALID')
    // 子层自检（同根值 4）：节点数 5 > 4，path 上浮挂 owner
    const childHit = violationsOf(err).find((v) => v.code === 'E_FLOW_BUDGET_NODES' && /config\.subplan\.nodes$/.test(v.path))
    assert.ok(childHit, `应有子层预算违规：${JSON.stringify(violationsOf(err).map((v) => [v.code, v.path]))}`)
    assert.ok(childHit.message.includes('5'), `子层消息应含节点数 5：${childHit.message}`)
    assert.ok(childHit.message.includes('maxNodes=4'), `子层消息应用根声明值 4（同源）：${childHit.message}`)
    // 根总量检查同源在场：根 3 + 嵌套 5 = 8 > 4（path=nodes，不带 subplan 前缀）
    const rootHit = violationsOf(err).find((v) => v.code === 'E_FLOW_BUDGET_NODES' && v.path === 'nodes')
    assert.ok(rootHit, `应有根总量违规：${JSON.stringify(violationsOf(err).map((v) => [v.code, v.path]))}`)
    assert.ok(rootHit.message.includes('8'), `根总量消息应含 8：${rootHit.message}`)
    return true
  })
})
