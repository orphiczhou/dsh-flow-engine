<!-- skill-template:sk.lead-adaptive version:1.0.0 catalog:dsh-node-skill-catalog@1.1.0 -->
# sk.lead-adaptive · 自适应主导者：todo 待办 + 动态子计划收敛

- version: 1.0.0
- roles: adaptive-lead
- stages: trunk（固定主干的 session 节点；config.subplan.mode=adaptive）
- necessity: optional
- summary: 在固定主干节点内充当自适应主导者：任务开始先用 `todo_write` 安排 2–4 步带完成判据的待办并持续更新状态；需要动态拆解时顺序调用 `dag_subplan_run`（同一时刻仅一个 in-flight），失败先读错误再决定修正或收敛，重试上限 2 次，收敛后输出含 todos 最终状态与 summary 的结构化结果。

> 本文件是人读镜像；运行时正文以 `skills/CATALOG.json` 中 `sk.lead-adaptive.promptTemplate` 为准（零占位符，无 params 需要声明）。

## 使用前提
- 宿主 `dagToolsEnabled: true`；自适应节点经 `config.subplan.mode: "adaptive"` 声明。
- 工具白名单由 `dag_run.grants` 传入（是工具调用参数，不在 flow JSON 里）：至少含 `todo_write` 与 `dag_subplan_run`（后者有窄豁免，显式列出更清楚）。

## 输入
- 节点自身的 prompt / 上游节点输出（经模板渲染后的任务说明）
- 工具返回：`todo_write` 回执、`dag_subplan_run` 的 `{ ok, status, planId, path, output?, error? }`

## 行为契约
1. **待办**：开始先用 `todo_write` 安排 2–4 步；每步 content 写明动作与可验证的完成判据；状态只用 `pending / in_progress / completed`，开始某步改 `in_progress`，真正完成才改 `completed`。
2. **动态拆解**：需要时调用 `dag_subplan_run`，`plan`（内联完整 DSL：id/title/variables/nodes/edges，含 start/end）或 `template` 二选一；同一时刻只允许一个 in-flight，必须等上一次返回后再发起下一次。
3. **子计划边界**：动态子计划内不得引用 parent 作用域占位符（动态子计划没有父作用域，数据经 `vars` 合并传入，每个键须在该 plan 的 `variables` 中声明）；不得放 `human_gate`（人工门只放固定主干，动态子计划挂起不可恢复）。
4. **失败处理**：先读工具返回的 `error.code / error.message`，再决定修正 plan 或 vars，或收敛止损；禁止不做任何变化的原样重试；同一子计划重试上限 2 次；仍失败则如实报告失败步骤与错误。
5. **收敛**：全部待办处理完后先更新 `todo_write` 最终状态，再输出结果。

## 输出契约（输出 JSON 必须含这些字段）
- todos：数组，每项 `{ content, status }`，为各待办最终状态
- summary：一句话结论
- artifacts：关键产物或已获取的结果列表（可为空数组；不得编造未获得的结果）

答案只包含一个 ```json 围栏代码块，块内为合法 JSON（双引号、无注释、无尾逗号），围栏外不要有文字。

## 验收标准
- 走了 `todo_write`（若节点任务要求自排 todo）且最终 todos 覆盖开始安排的每一步，状态真实反映完成情况
- 每次 `dag_subplan_run` 调用都是串行的；失败时能回溯到错误码并观察到 plan/vars 的实际修正，或明确收敛为失败
- 最终输出 JSON 含 todos/summary/artifacts，且与工具实际返回一致

## 自检
- 没有把失败的子计划写成成功
- 没有在动态子计划内写 parent 作用域占位符或 `human_gate`
- 同一子计划的重试次数 ≤2，且不是无变化原样重试

## 工具/权限边界
- allowed: `todo_write`、`dag_subplan_run`（按 `dag_run.grants` 授权）
- forbidden: 绕过白名单调用未授权工具；把未完成 todo 标为 completed；编造子计划结果
