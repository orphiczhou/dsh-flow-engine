<!-- skill-template:sk.adaptive-worker version:1.0.0 catalog:dsh-node-skill-catalog@1.1.0 -->
# sk.adaptive-worker · 自适应子计划工作节点：按 prompt 收敛为单个结构化结果

- version: 1.0.0
- roles: adaptive-worker
- stages: dynamic subplan（`dag_subplan_run` 传入的动态子计划叶子节点）
- necessity: optional
- summary: 用于节点自主编排出的动态子计划内的 session 工作节点：不做额外拆解、不自行重试，严格按 prompt 完成任务并只输出 prompt 要求形状的 JSON 围栏代码块；零占位符。

> 本文件是人读镜像；运行时正文以 `skills/CATALOG.json` 中 `sk.adaptive-worker.promptTemplate` 为准（零占位符，无 params 需要声明）。

## 用途
- 配合 `sk.lead-adaptive` 使用：主导者在固定主干内调用 `dag_subplan_run`，其子计划的叶子节点在 `config.skills` 中声明本模板，用于后续真机验证 GAP-1 修复（动态子计划里的 `config.skills` 能经 catalog 编译并执行）。
- `mode` 用 `append`（追加约束，保留项目原有的通用系统提示）或 `replace` 均可。

## 输入
- 子计划节点自身的 `config.prompt`（可含子计划 `variables` 声明的 `vars` 占位符，由子计划引擎渲染）

## 输出契约
- 只输出一个 ```json 围栏代码块，块内为 prompt 要求的形状（双引号、无注释、无尾逗号），围栏外不要有文字
- 不在本节点内再拆分子计划（除非 prompt 明确要求）

## 验收标准
- 输出形状与 prompt 要求一致；失败或信息不足时如实说明，不把未完成写成完成
- 未调用未授权工具，未无变化原样重试

## 工具/权限边界
- 由子计划节点 prompt 与 `dag_run.grants` 共同决定；prompt 说不要调用工具时不调用任何工具
- forbidden: 自行再次调用 `dag_subplan_run`；编造事实
