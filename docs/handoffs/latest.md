# M2-T04b 未决订单核对交接

运行 `make probe-reconciliation` 可复现未决计划、超过 60 秒的人工核对提示，以及真实命令行进程被终止和重启。买单已受理、回包丢失且前五次暂时查不到时，第六次读回原单的部分成交。期间总计 1 次主动提交、1 笔外部订单，原有 60.06 USDT 预留持续占用。[实测结果](../verification/M2-T04b.md)

`fin-agent reconciliation` 和 `GET /api/reconciliation` 展示活动周期中的未决意图、查询时间及人工核对数量。`fin-agent reconcile-replay SOCKET RUNTIME_DIR` 在同一部署所有权下运行只读核对。迁移 010 保留旧未决发生时点。启动账户比对和查回原单后的账户重查均已接入，成交与费用的逐笔入账仍由 M2-T05 接续。[运行契约](../replay-reconciliation.md)

M2-T01、T02a、T02b、T03a、T03b、T04a 和 T04b 独立离线验收为 PASS。M0、M1 完整 Gate 为 BLOCKED，M2–M7 为 NOT_RUN。真实模型、新闻及 Testnet 账户和委托按项目负责人要求保留。[里程碑](../milestones.md)

下一份离线工作为 M2-T05a。在活动账户周期内按标的和外部成交号幂等记账，保存价格、成交量、费用与资产，核对累计成交及剩余预留。用重复与乱序事件、受理后崩溃及停机成交补齐 A08、A10。后续接入撤单与终态释放、断线补采、旧备份隔离和最小审批界面。[M2 计划](../project-plan.md#145-m2-确定性交易链)
