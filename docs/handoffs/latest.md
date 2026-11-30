# M2-T02a 离线提案交接

Go 1.27.4 下运行 `make probe-proposal` 可查看固定人工提案的首版和金额修改版。两版均显示实际规范化后的限价、数量、到期时间、名义金额和哈希。用户选择的引用须与服务端当前版本、归属、账本周期和环境相符。到期时刻起拒绝复核。[提案契约](../proposal-contract.md)

从新环境复现可执行 `make prepare` 及 `make check test-offline probe-image`。两版规范字节、哈希与十进制名义金额通过冻结样例核对。单元、真实 PostgreSQL、FakeBroker 跨进程恢复及固定指标镜像回归通过。[本包验证](../verification/M2-T02a.md) · [前一包交易所夹具](../verification/M2.md)

M0、M1 完整 Gate 为 BLOCKED，M2–M7 为 NOT_RUN。M2-T01 和 M2-T02a 的独立离线验收为 PASS，父任务 M2-T02 为 IN_PROGRESS。项目负责人选择保留真实模型、新闻及 Testnet 账户和委托验收。[里程碑](../milestones.md)

下一个独立离线工作包可准备真实 PostgreSQL 的修改与确认竞争夹具。用同一提案启动两个会话，记录胜出版本、意图、预留、outbox 和审计的行数，并注入事务回滚。完整审批接入遵循 M1 的进入条件，成功确认须与 M2-T03 的原子提交衔接。[父任务](../tasks/M2-T02.md)
