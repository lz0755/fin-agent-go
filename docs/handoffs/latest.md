# M6 回归矩阵交接

M6-T01 已用 Go 1.27.4 完成 A01 至 A26 的离线回归。运行 `make prepare` 后执行 `make test-matrix`，从终端的 `matrix_results=` 目录读取 `report.json`。按报告中的测试名和行号，可在 `go-test.jsonl` 对照原始断言及业务计数。每次运行各有其所在版本、容器能力和完整进程日志。[运行手册](../regression-matrix.md) · [逐项验收与原始结果](../verification/M6-T01.md)

六个观察窗口包括正常批准、拒绝、两路来源诱导和两个交叉故障。共观察到 2 次提交、2 笔外部订单，有效审批均可核对，重复外部订单为 0。故意丢失发送权的数据库 COMMIT 回包后，该窗口未对外发送，仍保留 1 笔待人工核对的意图和 60.06 USDT。[交叉故障断言](../../integration/matrix_recovery_test.go) · [冻结清单](../../evals/fixtures/regression-matrix-v1.json)

**下一独立工作包为 M6-T02。** 按计划建立研究样本与 30 个分类注入样本，按事件隔离开发集和冻结集，逐例保存来源、观察时间、证据等级与预期断言。盘点已有 A 层场景并对照 40 至 60 个场景的目标。为 20 至 30 个 B 层研究快照准备可供人工核对的记录，分别记载人工核对状态和真实模型执行状态。真实模型、费用、新闻录制和 Testnet 验收继续按负责人安排保留。完整 Gate M6 为 NOT_RUN。[样本要求](../project-plan.md#132-第一批数据与场景) · [M6 状态](../verification/M6.md) · [里程碑](../milestones.md)
