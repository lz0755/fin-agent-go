# M6 单多 Agent 对照与下一工作包

M6-T03 已用生产研究 CLI 和固定模型响应完成 48 对离线研究。24 份快照、两个读取方案分别执行单 Agent 与双 Agent，每个市场事件仅属于一个分区。可通过 `make test-agent-comparison` 复现并查看 `comparison_results=` 目录中的逐例记录。另有 72 份人工风控控制提案，合法卖单误拒 0/24，违规卖单拦截 48/48。[对照验收](../verification/M6-T03.md) · [运行手册](../agent-comparison.md)

冻结集的新闻方案覆盖 15 份快照。单 Agent 和双 Agent 的固定模型调用分别为 29 与 61 次，模拟费用分别为 3,177,000 和 6,907,000 纳美元。两者实付均为 0。失败、过期降级和数值单位错误都保留在样本与指标分母中。使用相同的固定输入不能换算真实市场研究优势。[原始事件与报告](../../evals/results/agent-comparison-v1.zip) · [样本协议](../../evals/fixtures/agent-comparison-v1.json)

**下一独立工作包为 M6-T04。** 复用研究的受理与完成时间，将成功、降级、失败的 P50/P90 分层。另对离线订单提交确认、终态到达、未知结果解决分别计时，披露计算容器排队、资源峰值、回收状态、费用和未决计数。按观察窗口区分未知订单和普通失败，所有负载使用本地回放设施。[指标口径](../project-plan.md#134-指标口径) · [M6 状态](../verification/M6.md)

真实模型、真实新闻录制与 Testnet 验收保留，独立人审仍为 0/24，完整 Gate M6 为 NOT_RUN。[人工核对表](../../evals/reviews/research-corpus-v1.csv) · [里程碑](../milestones.md)
