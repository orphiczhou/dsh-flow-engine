// URE P0（T-U02）新事件名的**单一真源**：journal.js 的 `JOURNAL_EVENT` 与 events.js 的 `EVENT_TYPE` 都从这里取值。
// 为什么单独成文件：`test/m1-perm.test.js` [A48.1]（HB-1 结构断言）规定 src/ 中除 engine.js / journal.js 外
// 任何文件不得引用 `JOURNAL_EVENT` 或 `.append(`——events.js 若直接 import journal.js 会破该红线，
// 故把纯常量下沉到这个零依赖叶子模块（本文件不 import 任何东西、不写账本）。
//
// 口径（docs/04 §5.5 后 2026-12-03 注记①）：不扩 `order.cls` 闭集；`path / planId / attempt` 只落 payload，
// 不进 hash body。T-U02 只登记名字与 cls 映射（未登记事件写不进 journal，写侧 fail-closed）；
// 各事件的发出方与字段见 docs/18 §6 / docs/20 §3，由后续任务（T-U05/T-U13/T-U17/T-U19/T-U21a/T-U28/T-U31 …）实现并补负例。
export const URE_P0_EVENT = Object.freeze({
  /** 子计划生命周期（递归调用）：`plan/opened{path, parentPath, planId, origin, depth, planDigest, …}` → `plan/closed{path, status, spent, childPaths, closedReason}`。 */
  PLAN_OPENED: 'plan/opened',
  PLAN_CLOSED: 'plan/closed',
  /** 门禁全链（docs/20 AI-9）：`gate/requested` → `gate/waiting` → `gate/presented` → `gate/decided` → `gate/applied`；闭合亦可经 `gate/expired` / `gate/stray`；amend 校验失败 → `gate/amend-rejected`。 */
  GATE_REQUESTED: 'gate/requested',
  GATE_WAITING: 'gate/waiting',
  GATE_PRESENTED: 'gate/presented',
  GATE_APPLIED: 'gate/applied',
  GATE_EXPIRED: 'gate/expired',
  GATE_STRAY: 'gate/stray',
  GATE_AMEND_REJECTED: 'gate/amend-rejected',
  /** 等待态保护（docs/20 AI-20）：外部中断请求的受理/拒绝留痕。 */
  INTERRUPT_ACCEPTED: 'interrupt/accepted',
  INTERRUPT_REJECTED: 'interrupt/rejected',
  /** 取消终态（docs/20 AI-17）：锚点 = `cancel/requested`。 */
  CANCEL_REQUESTED: 'cancel/requested',
  CANCEL_PROPAGATED: 'cancel/propagated',
  CANCEL_ACK: 'cancel/ack',
  /** 子路径收口（递归调用）：`path/ended{path, status}`；父 close 前全部子已 close（docs/20 AI-4 ⑤）。 */
  PATH_ENDED: 'path/ended',
  /** 迟到结果丢弃：`late/resultDropped{path, kind, seq, reason}`。 */
  LATE_RESULT_DROPPED: 'late/resultDropped',
  /** 作用域检查点（docs/20 AI-7a/7b）：`scope/check{atSeq, activeMs, wallMs, pausedMs, concurrencyHighWater, nodesStarted, retries, budgetSpent}`。 */
  SCOPE_CHECK: 'scope/check',
  /** 验证策略层（docs/18 §3；U-R10a 不可弱化）：`verify/started{policyId, policySource, criticality, verifierKind}` → `verify/result{verdict, evidenceRefs, executor}`。 */
  VERIFY_STARTED: 'verify/started',
  VERIFY_RESULT: 'verify/result',
  /** artifact 引用（U-R07）：`artifact/written{path, declaredPath, resolvedPath, sha256, bytes, producerPath, …}` / `artifact/read{artifactId, callerPath, allowed}`。 */
  ARTIFACT_WRITTEN: 'artifact/written',
  ARTIFACT_READ: 'artifact/read',
  /** 节点工具白名单（docs/18 §6）：`tool/rejected{tool, callerPath, reason}`。 */
  TOOL_REJECTED: 'tool/rejected',
  /** 写者锁/单写者断言（docs/16 UB-11）：`write/rejected{seq, writerId, reason}`。 */
  WRITE_REJECTED: 'write/rejected',
  /** 单编排根（docs/16 UB-12 / docs/20 AI-16）：`dag_run/rejected{reason, callerSession}`。 */
  DAG_RUN_REJECTED: 'dag_run/rejected',
})

/**
 * PR-04（D-14 有环 DAG 回边 + 条件门限，仅 `dag` 面回边生效）事件名（单一真源同上）：
 * - `cycle/rearm{regionId, iteration, traversals, reArmed:[nodeId], edgesReset:[{from,to}], path}`：
 *   回边第 k 次选中（k ≤ maxTraversals）→ 域内节点重臂 pending（attempts 保留）、域内非回边边重置 PENDING；
 *   epoch 在记录前 bump（该事件落新 epoch → 下一轮全部事件序在其后）。
 * - `cycle/exit{regionId, iterations, traversals, reason, path}`：回边不再选中，域收口出环；
 *   `reason` 闭集 = `{'condition' | 'traversal-cap' | 'skipped' | 'failed'}`——
 *   `condition`/`traversal-cap` 为主路径（回边已求值，设计 §3.3——continue-null 的失败源照常求值回边，
 *   循环照常推进直至门限/条件收口，见 engine.js `_settleNodeFailure` 出边语义）；
 *   `skipped`/`failed` = 防御性收口（回边相位列缺：源被本轮跳过、回边从未求值 → `skipped`；
 *   崩溃截断在源 `node/settled{failed}` 与回边 `edge/selected` 之间 → `failed`）。
 * - 回边 `edge/selected` 额外带 `traversal`（1-based 序号；设计 §2.4/§3.6 审计口径——
 *   selected:true = 即将开启的第 k 次遍历，k ≤ maxTraversals；非回边边不带该字段）。
 * - 两事件 attempt 恒 1（P2-③：与 T-U31 计划级事件族归一；草案 §2.3 的 attempt:0 未采纳）。
 */
export const URE_CYCLE_EVENT = Object.freeze({
  CYCLE_REARM: 'cycle/rearm',
  CYCLE_EXIT: 'cycle/exit',
})
