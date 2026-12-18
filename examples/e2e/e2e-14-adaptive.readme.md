# e2e-14-adaptive（D-08 节点主导编排真机样例）

文件：`e2e-14-adaptive.flow.json`。`lead` 节点声明 `config.subplan: { mode: "adaptive" }`（只有活跃 adaptive 节点会话才可调用 `dag_subplan_run`），并通过 `dag_subplan_run` 自建子计划。

启动时必须给 dag run 授权闭包（`grants`），样例本身不携带运行期授权（grants 是 `dag_run` 的运行参数，不是 flow DSL 字段）：

```json
{ "flowPath": "examples/e2e/e2e-14-adaptive.flow.json", "grants": ["dag_subplan_run"] }
```

要求：`dagToolsEnabled: true`（插件配置）；若使用 `template` 或 `saveAs`，还需配置 `orchestration` 的模板目录（T-U36）。

预期：lead 先提交一个缺 start/end 的 fragment（返回 `ok:false`，`E_SUBPLAN_INVALID`，零 `plan/opened`），再提交完整 DSL（返回 `ok:true`）；子计划执行后出现 `plan/opened{origin:'adaptive'}` 与 `plan/closed`；run `SUCCEEDED`，end 输出含工具返回对象。
