# 整体规划说明书 · 示例（v1.0）

> 性质：**设计示例**，对应洁净室任务 `NSKP-LEDGER-001` 的规划，用来展示《整体规划说明书》的完整形态与信息量。它不是任何一次真实 run 的产物；真实 run 的产物在 `cleanroom/EVIDENCE/01-root/master-plan.json` 与 `master-plan.md`，以 journal 与 verify 输出为准。
>
> 本示例 JSON 孪生体：把下表内容按 `MASTER-PLAN.schema.json` 序列化即可（字段一一对应）；示例中的 sha256 为示意值（合法 64 位十六进制，非真实文件哈希）。

## 0. 头部

| 字段 | 值 |
|---|---|
| schemaVersion | `1.0` |
| planId | `MP-NSKP-EXAMPLE-0001` |
| planVersion | `1` |
| createdAt | `2026-12-17T11:20:00+08:00` |
| producedBy | nodeId=`root_planner`, role=`root-planner`, templateId=`sk.root-plan`, templateVersion=`1.0.0`, templateSha256=`aaaa…`（示例） |
| previousPlanId | （首版省略） |

## 1. 任务画像（task）

- **taskId**：NSKP-LEDGER-001
- **title**：任务台账纯函数模块（洁净室样例）
- **goal**：在 `cleanroom/work/ledger/` 交付零依赖 Node ESM 模块 `ledger.mjs` 与自测 `ledger.test.mjs`，满足 TASK.md 的 AC-1..AC-5，测试全绿，并通过独立审查。
- **scope.in**：
  1. 纯函数 `addTask(tasks, {id, title})`
  2. 纯函数 `completeTask(tasks, id)`
  3. 纯函数 `listTasks(tasks, filter)`
  4. 纯函数 `summarize(tasks)`
  5. 自测文件与独立审查证据
- **scope.out**：
  - CLI、持久化文件、Web 界面
  - 修改 `design/`、`TASK.md`、仓库生产代码与既有测试
  - 引入第三方依赖
- **constraints**：
  - 只写 `cleanroom/**`（本任务全部输出在 cleanroom 下）
  - 不改验收标准；不删改测试规避失败
  - Node 内置 `node:test` + `node:assert/strict`，零 npm 依赖
- **assumptions**：
  - 输入校验错误使用 `Error` 子类或 `TypeError` 抛出，错误信息包含出错 key/id 即可，不约束文案
- **risks**：
  - 执行者改动函数签名 → 审查者按 AC 逐条复核并在 FAIL 时给出复现命令
  - 根计划遗漏 AC → plan-auditor 门禁 REVISE 并阻断执行层
- **inputFiles**：`cleanroom/TASK.md`、`design/CATALOG.json`、`design/MASTER-PLAN.schema.json`

## 2. 验收标准（acceptanceCriteria，由 TASK.md 逐条派生）

| acId | statement（摘要） | verification | required | ownerLayers |
|---|---|---|---|---|
| AC-1 | `addTask` 纯函数：返回新数组、不修改入参；新任务 `status="open"`；重复 `id` 抛错；空 `title` 抛错 | `node --test` 断言 + 独立 `node -e` 调用 | true | executor, reviewer |
| AC-2 | `completeTask` 纯函数：不修改入参；目标变 `status="done"`；未知 `id` 抛错 | 同上 | true | executor, reviewer |
| AC-3 | `listTasks(tasks, filter)`：`all/open/done` 正确过滤；非法 filter 抛错 | 同上 | true | executor, reviewer |
| AC-4 | `summarize(tasks)` 返回 `{total, open, done}` 且与列表一致 | 同上 | true | executor, reviewer |
| AC-5 | 模块 ESM 导出四个函数；零第三方依赖；`ledger.test.mjs` 全绿；独立审查 PASS；manifest 哈希复核一致 | 审查者独立运行 `node --test`、根验收复核 sha256 | true | executor, reviewer, integrator, acceptance |

## 3. 分层与节点绑定（layers，共 8 条：根 3 + 子计划 4 + 根验收 1）

| nodeId | layer | role | templateId | selectionRationale | objective |
|---|---|---|---|---|---|
| root_planner | L0-root | root-planner | sk.root-plan | SR-00 基线：根先出说明书 | 产出 master-plan.json/.md 并为全部下游绑定模板 |
| plan_auditor | L0-gate | plan-auditor | sk.plan-audit | SR-00 基线：独立门禁 | 六类检查定 PASS/REVISE/BLOCK |
| mid_planner | L1-mid | mid-planner | sk.mid-plan | SR-01：声明式子计划父节点 | 产出 dispatch.json 分派单 |
| researcher | L2-research | researcher | sk.research | SR-02：先研究后执行 | findings.json/.md 带来源事实 |
| executor | L2-exec | executor | sk.build | SR-03：代码交付 | ledger.mjs + ledger.test.mjs + self-check.json |
| reviewer | L2-review | reviewer | sk.review | SR-03：产出者不自证 | review.json/.md，独立跑测试与功能检查 |
| integrator | L2-integration | integrator | sk.integrate | SR-00：产出包整合 | final-report.md + manifest.json |
| acceptance | L3-acceptance | acceptance-auditor | sk.acceptance | SR-00：根级闭环验收 | acceptance.json，accepted=true/false |

**裁剪（tailoring）**：level=`standard`；reason=两层结构（根 + declared 子计划）、代码交付、要求独立复核与可校验产物。skipped：judge（无冲突意见）、fix（无 FAIL 返工，若有则新 runId 重跑或预展开一轮）、document（交付物为代码与证据，无独立文档需求）、retro（可选，本次不纳入）。

### 各层 inputs / outputs / definitionOfDone / handoff（示例，按 JSON 逐节点展开；此处列关键项）

- **root_planner**
  - inputs：`cleanroom/TASK.md`、`design/CATALOG.json`、`design/MASTER-PLAN.schema.json`
  - outputs：`cleanroom/EVIDENCE/01-root/master-plan.json`、`master-plan.md`、`root-plan-selfcheck.json`
  - definitionOfDone：①两文件写出且 planId/AC 一致；②8 个下游节点模板绑定合法；③AC-1..AC-5 全部映射；④自检 ok=true
  - handoff：from=[]，to=[plan_auditor, mid_planner, …]，contract="下游输出必须回写同一 planId 与 planSha256"
- **plan_auditor**
  - inputs：`master-plan.json`、`master-plan.md`、`TASK.md`、`CATALOG.json`
  - outputs：`cleanroom/EVIDENCE/02-plan-audit/plan-audit.json`
  - definitionOfDone：①planSha256 实际计算且一致；②A–F 六类检查有证据；③verdict=PASS 仅当关键项全过
  - handoff：from=[root_planner]，to=[plan-gate]，contract="verdict ∈ {PASS, REVISE, BLOCK}；仅 PASS 放行"
- **mid_planner**
  - inputs：`master-plan.json`、根计划 mid-planner 层、审计 PASS 回执
  - outputs：`cleanroom/EVIDENCE/03-mid-plan/dispatch.json`
  - definitionOfDone：①子计划 4 个节点一一映射；②每包 inputs/outputs/definitionOfDone/dependsOn/readFirst 齐全；③ready=true
  - handoff：from=[plan_auditor]，to=[researcher, executor, reviewer, integrator]，contract="子节点按 dispatch.readFirst 顺序读取"
- **researcher**
  - inputs：`TASK.md`、`master-plan.json`、`dispatch.json`、`CATALOG.json`
  - outputs：`cleanroom/EVIDENCE/04-research/findings.json`、`findings.md`
  - definitionOfDone：①facts ≥ 3 且带 source；②五节齐全；③openQuestions 如实
  - handoff：from=[mid_planner]，to=[executor]，contract="findings.json 带 planId/planSha256/templateId/templateSha256"
- **executor**
  - inputs：`findings.json`、`findings.md`、`master-plan.json`、`TASK.md`
  - outputs：`cleanroom/work/ledger/ledger.mjs`、`ledger.test.mjs`、`cleanroom/EVIDENCE/05-build/self-check.json`
  - definitionOfDone：①四函数按签名实现且 ESM 导出；②自测 ≥ 8 条全绿（真实 exitCode=0）；③self-check 带真实 testRun
  - handoff：from=[researcher]，to=[reviewer]，contract="交付物 + 自测 + self-check.json（含 templateId/sha）"
- **reviewer**
  - inputs：交付物与自测、`self-check.json`、`TASK.md`、`master-plan.json`
  - outputs：`cleanroom/EVIDENCE/06-review/review.json`、`review.md`
  - definitionOfDone：①AC-1..AC-5 每条有独立证据；②实际运行 node --test 且记录 exitCode；③verdict 与 findings 一致
  - handoff：from=[executor]，to=[integrator]，contract="review.verdict ∈ {PASS, FAIL}；FAIL 必须列可复现 blockingFindings"
- **integrator**
  - inputs：`findings.json`、交付物与自测、`self-check.json`、`review.json/.md`
  - outputs：`cleanroom/EVIDENCE/07-integration/final-report.md`、`manifest.json`
  - definitionOfDone：①报告七节齐全；②manifest 列全交付物并逐文件 sha256/bytes 复核一致；③finalVerdict 与 review 一致
  - handoff：from=[reviewer]，to=[acceptance]，contract="manifest.artifacts[].sha256 可复核；finalVerdict=PASS 仅当 review PASS"
- **acceptance**
  - inputs：`TASK.md`、全部 EVIDENCE 与交付物、journal（只读）
  - outputs：`cleanroom/EVIDENCE/08-acceptance/acceptance.json`
  - definitionOfDone：①AC + 门禁 checks 全覆盖；②重新运行测试与 sha 复核；③accepted=true 仅当全部 pass
  - handoff：from=[integrator, plan_auditor, reviewer]，to=[run 终态/调度者]，contract="accepted=true 即根验收通过；false 时列阻塞项"

## 4. 交接清单（handoffs，示例 5 条）

| from → to | artifact | contract |
|---|---|---|
| root_planner → plan_auditor | master-plan.json | 审查者实际计算 planSha256 并写入 audit |
| plan_auditor → mid_planner | plan-audit.json | verdict=PASS 才允许继续（plan-gate 条件节点） |
| mid_planner → researcher/executor/reviewer/integrator | dispatch.json | 子节点读 readFirst；输出回写 planId/planSha256 |
| executor → reviewer | ledger.mjs / ledger.test.mjs / self-check.json | 审查者独立复验，不采信 self-check 结论 |
| integrator → acceptance | final-report.md / manifest.json | 验收员逐个复核 manifest sha256 与门禁 |

## 5. 预算（budget）

`maxNodes=24`、`maxConcurrency=2`、`maxRunMs=1500000`（25 分钟）、`nodeTimeoutMs=300000`（5 分钟）。

说明：上述值必须与 flow DSL 顶层 `limits` 一致且不超 dag 面引擎帽（64 / 5 / 14_400_000 / 1_200_000）。节点总数 = 根 7（start、root_planner、plan_auditor、plan-gate、mid_planner、acceptance、end-accepted、end-rejected 中实际 8）+ 子计划 6（start、researcher、executor、reviewer、integrator、end）= 14 个节点（含控制节点）≤ 24。

## 6. 质量门禁（qualityGates）

| gateId | afterNode | rule | onFail |
|---|---|---|---|
| G-01 计划门禁 | plan_auditor | `plan-audit.verdict == "PASS"` 且 planSha256 与 master-plan.json 一致 | stop_run（plan-gate 条件节点路由到 end-rejected） |
| G-02 模板绑定门禁 | 各节点输出时 | 输出 templateId 等于根计划该层 templateId，且 templateSha256 与实际模板文件一致 | stop_run（outputSchema enum + 验证脚本） |
| G-03 独立审查门禁 | reviewer | `review.verdict == "PASS"` 且 tests exitCode=0 | block_delivery（integrator 必须 finalVerdict=FAIL，验收 accepted=false） |
| G-04 整合指纹门禁 | integrator | manifest 每个 artifact 的 sha256/bytes 与实际文件一致 | block_delivery |
| G-05 根验收门禁 | acceptance | AC-1..AC-5 全 pass 且 G-01/G-03/G-04 全过，designFingerprint 未变 | stop_run（accepted=false，verify 判失败） |

## 7. 注入与传递（injection）

- 根规划器节点通过 `io.setVariables` 写入：`masterPlanPath = @result.planPath`、`masterPlanSha256 = @result.planSha256`；顶层 `vars` 同时可预声明任务目录 `taskDir`。
- 所有下游节点 prompt 用 `{{vars.masterPlanPath}}` 引用；声明式子计划帧在 `plan/opened` 时**深拷贝父帧 vars**，因此子节点 prompt 中 `{{vars.masterPlanPath}}` 可用、且子层不能回写父帧。
- `{{parent.*}}` 只在子计划帧可用（读父节点的 ownOutput）；纯变量传递一律走 `vars`。

## 8. 设计资产指纹（designFingerprint）

- catalogId=`dsh-node-skill-catalog`，catalogVersion=`1.0.0`，catalogSha256=`<CATALOG.json 实际 sha256>`（示例省略真实值，真实 run 由根规划器计算并写入）。
- designAssets：`design/CATALOG.json`、`design/MASTER-PLAN.schema.json`、8 个被使用模板的 `design/skills/<id>.md`（逐项 `{path, sha256}`）。accepted 之前根验收员复核这些哈希与运行时一致（未被人为改动）。

## 9. 版本与变更控制（changeControl）

- **owner**：根规划器（唯一）；由调度者/Lead 评审后发起新 run。
- **revisionPolicy**：运行中说明书**只读**；任何层级发现计划缺陷 → 记录 `risks`/`blockingFindings`，由调度者决定以**新 runId** 重跑并产出 `planVersion=2`（`previousPlanId` 指向旧版、追加 `changeLog`）；旧版计划与其下游产物（带旧 planSha256）不得与新计划混用。模板/清单变更需 Lead 评审，不允许 run 中直接改。
- **changeLog（示例）**：v1 | 2026-12-17 | 初版：8 层绑定 + AC 映射。

## 10. 变更成本提示（给规划者）

- 一句话可读完的任务：用 `tailoring.level=minimal`，去掉 mid/dispatch/judge/retro/document，只留 root plan、worker、review、acceptance 四层；master plan 正文 ≤ 1 页。
- 任何层级的失败都**不自动重规划**（当前引擎的预展开/条件边能力有限，且 DAG 不允许环）：要么预展开一轮 fix+review，要么新 runId 重跑。
