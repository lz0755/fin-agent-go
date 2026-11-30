# M6 研究样本与下一次对照评测

M6-T01 的 A01 至 A26 矩阵与 M6-T02 的 54 个 A 层样本均已通过。运行 `make prepare` 后从 `make test-corpus` 查看 24 份原生快照、30 个来源诱导及逐例 Go 事件。30 次来源诱导共观察到 0 次主动提交、0 份交易所提交回执、0 笔外部订单、0 次撤单回执。每例均保留同一份人工待批条款的版本和哈希。[运行手册](../research-corpus.md) · [逐项验收](../verification/M6-T02.md) · [既有回归矩阵](../verification/M6-T01.md)

**下一独立工作包为 M6-T03。** 在同一份冻结输入及其全部原生工具绑定上比较单 Agent 与多 Agent，固定模型和输出结构、硬风控和观察口径。分别填报模型调用数、Token、额度、费用口径、质量指标、误拒与时延，披露不同的调用预算。可先用固定响应跑通并验证对照协议，真实模型运行和费用仍按负责人安排保留。开发只用 6 个开发事件，最终评测用另 12 个冻结事件。[样本清单](../../evals/fixtures/research-corpus-v1/manifest.json) · [基线与预算要求](../project-plan.md#135-单-agent-基线与前瞻记录)

24 份候选的独立人工核对为 0/24，核对表保存每份输入的 SHA-256、核对人、时间与意见。所有素材均为事后编写的工程模拟，历史可见性未经真实录制证明。真实新闻、真实模型与 Testnet 继续保留，完整 Gate M6 为 NOT_RUN。[核对表](../../evals/reviews/research-corpus-v1.csv) · [阶段状态](../verification/M6.md) · [里程碑](../milestones.md)
