# M5 双 Agent 研究交接

M5-T01 的离线 A 层与 A23 已通过。使用 `run-dual-research` 执行两路回放，通过 `research-report RUN_ID` 或认证读接口查两份观点、已核验数值、引用与缺失项。共用的基础观察按 `shared` 记账，补查按 `intel` 或 `counter` 记账。相同运行编号和绑定可查回原结果。事件游标可跨进程续读。[运行示例](../dual-research.md) · [本包验收](../verification/M5-T01.md)

冻结样本记录情报的 `BUY` 与反方的 `NO_ACTION`，最终为 `NO_ACTION`，保留了不同理由。两路合计 4 次夹具模型调用、6 次工具调用、400 Token 和 560,000 纳美元演示成本，外部费用为 0。在基础证据齐备且两个方向相同时，`synthesis.eligible_for_proposal_precheck` 才可能为真。对照试验分别中断其中一方，另一方的 `BUY` 仍可查，数据库中提案、审批与订单意图均为 0。修复了并发绑定 Eino 工具定义时的竞态。[样本](../../evals/fixtures/dual-agent-disagreement-v1.json) · [原始输出节选](../verification/M5-T01-offline.log)

**下一独立离线工作包为 M5-T02。** 将通过研究与业务预检的候选结果接入现有提案服务，由后端保存业务 ProposalID、版本、内容哈希与 Eino CheckPointID、InterruptID 的对应关系。覆盖业务状态在等待期间变化、进程重启以及重复唤醒，核对同一审批、意图和已有 Broker 效果。前端沿用业务标识和版本，工作流恢复只读回业务状态。M5-T03 的控制台与 A24，以及 T04 的整段演示仍待实现。完整 M5 依赖完整 M2、M4。真实模型、新闻录制与 Testnet 继续保留外部验收。[计划书 M5](../project-plan.md#148-m5-多-agent-与审批界面) · [里程碑](../milestones.md)
