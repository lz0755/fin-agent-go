# M4 单 Agent 离线阶段交接

用 `fin-agent research-report RUN_ID` 查回研究结论、原始观察的来源、逐条数值或引用的核验结果和费用。读服务提供 `GET /api/research-runs/{id}` 及可按 `Last-Event-ID` 续传的 `/events`。已有 v1 运行保留原编号和输入。固定计算作业已结束时仍可凭回执重读报告。归档丢失会撤下结论并保留其余已证实的观察。[运行示例](../research-reports.md) · [迁移 023](../../migrations/023_research_events.sql)

M4 的 A 层已通过。冻结的五种工程样本共计 10 次夹具模型调用、8 次工具调用、917 Token，按演示价格计 1,277,000 纳美元，外部费用为 0。真实模型 B 层及前置 M3 的完整 Gate 保留，M4 完整状态为 BLOCKED。真实新闻录制和 Testnet 同样按项目负责人的选择待验。[逐例记录](../../evals/results/single-agent-offline-v1.json) · [M4 验收](../verification/M4.md) · [里程碑](../milestones.md)

**下一独立离线工作包为 M5-T01。** 用相同冻结快照、只读工具与共享预算并发运行情报和反方两个分支，保存各分支状态、分歧及结构化汇总。优先验证 A23 的失败和取消路径，证据不足或任一必需分支未完成时仅展示已完成的研究。正式 M5 入口仍依赖完整 M2 与 M4。[计划书 M5](../project-plan.md#148-m5-多-agent-与审批界面)
