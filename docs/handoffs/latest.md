# M2-T01 离线夹具交接

Go 1.27.4 的首批底座已在 M0、M1 验证。新工作包提供 `broker.Orders` 契约和单账户周期的 FakeBroker。测试通过私有 Unix socket 访问服务，模拟交易所在独立 PostgreSQL 数据库中保留订单、成交、脚本进度和接收次数。业务程序、研究工具、配置样例均没有接入新的提交入口。[Broker 契约](../broker-contract.md)

复现命令为 `make prepare` 及 `make check test-offline probe-image`。冻结脚本把第一次已受理的提交回包丢弃，第一轮查单暂不可见。提交探针被 SIGKILL 后又出现 0.25 的外部成交，新进程在两次查单后读到了同一外部订单和成交，主动提交数为 0。另一个样例用相同 ClientOrderID 得到两个不同外部订单号。[M2 验证](../verification/M2.md)

M0、M1 完整 Gate 继续保留 BLOCKED。M2-T01 离线工作包为 DONE，Gate M2 为 NOT_RUN。业务审批、发送屏障、余额和敞口预留、对账及旧备份隔离需要按 M2-T02 至 T06 实施。M3–M7 完整 Gate 仍为 NOT_RUN。[里程碑](../milestones.md)

真实模型、签名 Testnet 账户、付费新闻与委托仍待项目负责人开放对应条件。离线下一份独立输入可准备 M2-T02 的规范化审批载荷、哈希和过期边界夹具。完整交易实现遵循 M1 的进入条件。此前的数据底座与运行证据见 [M0](../verification/M0.md) 和 [M1](../verification/M1.md)。
