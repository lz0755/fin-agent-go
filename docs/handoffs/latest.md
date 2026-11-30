# M2-T05b 回放撤单交接

运行 `make probe-cancels` 可复现部分成交与撤单竞争、回包丢失、熔断撤买、旧库升级以及真实进程终止和恢复。已知订单可用 `fin-agent request-cancel INTENT_ID KEY` 排队。在同一运行目录使用 `reconcile-replay SOCKET RUNTIME_DIR --process-cancels` 处理请求，`fin-agent orders` 和 `GET /api/orders` 展示原始意图、交易所状态、撤单状态、预留与终态释放额。[运行说明](../replay-cancels.md)

0.6 BTC 买单先成交 0.2 BTC，撤单途中再成交 0.1 BTC。两笔成交保留，现金净变动为 −30.03 USDT，最终释放剩余的 30.03 USDT。另一次真实 CLI 在交易所接受撤单后被 SIGKILL，恢复进程补查结果，交易所累计只收到一次撤单。[验收记录](../verification/M2-T05b.md)

M0、M1 的独立离线包已验，完整 Gate 等待外部验收条件。M2 累计九个离线工作包通过，已覆盖 A11 和 A13。M2–M7 完整 Gate 尚未运行。真实模型、新闻与 Testnet 验收按项目负责人要求保留。[里程碑](../milestones.md)

下一项为 M2-T05c 的 A12。用可中断的本地订单事件连接，在断线期间制造成交或终态，验证独立查询能补齐漏失记录、重连与重复投递不会重复记账；另测旧周期连接的延迟事件。后续 T06 覆盖旧备份隔离、显式恢复和最小操作页面。[M2 计划](../project-plan.md#145-m2-确定性交易链)
