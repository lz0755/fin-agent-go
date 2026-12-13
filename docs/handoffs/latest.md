# 离线版交接

2026-12-13 的[评审修复工作包](../tasks/review-2026-12-13.md)基于 `70ff4d3`。使用当前提交构建，或下载同次 CI 的 `fin-agent-go-review-linux-amd64`。修复涉及回执、旧挂单、最新独立行情、唯一发送器、严格 JSON 和格式检查。已有环境重启、每日备份模板、保留预览和请求追踪见[运行说明](../operations/review-repairs.md)。[验证记录](../verification/review-2026-12-13.md)区分本次执行与原归档，后者对当前代码为 STALE。

优先核对对应 PR 的完整矩阵和竞态结果。外部模型、真实新闻与 Testnet 暂留后续授权阶段。单机回放使用原独立账本，旧备份必须走恢复隔离。

`offline-v1` 的应用固定在 `ecd9395be308a43eaf82712dce9d929d9c0233a4`。可从交付包启动 Linux/amd64 程序，或用随附的 Git bundle 独立克隆源码及升级历史。已归档原始 CI、快照标识、真实模型验收以外的工程测量和故障记录。[交付包与命令](../../releases/offline-v1/README.md) · [最终复验](../verification/M7-T04.md)

34 个原计划工作包均有离线证据。完整任务状态为 25 项 DONE、9 项 BLOCKED。M0 至 M7 的完整 Gate 仍受外部条件和阶段依赖约束。在 `replay` 中可运行研究、人工审批、委托、撤单及恢复，外部采集入口和相应验收范围见运行手册。[逐包对照](../../releases/offline-v1/work-packages.tsv) · [风险与 Gate](../../releases/offline-v1/GATES.md)

后续验收需要独立研究评阅人核对 24 份样本、项目负责人给定模型与费用边界、取得真实新闻录制证据，以及在授权的 Testnet 账户上按范围核对。独立签核当前为 0/24。保留原始版本，取得新证据后分别更新相应层级与 Gate。[评阅表](../../evals/reviews/research-corpus-v1.csv) · [测量与条件](../operations/results.md)
