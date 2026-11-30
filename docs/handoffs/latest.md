# M0、M1 首阶段交接

当前可在 Go 1.27.4 上运行本机回放。构建和测试入口是 `make prepare` 与 `make check test-offline probe-image`。运行自己的开发数据库和 API 见 [README](../../README.md)。数据和账户写入都由本机命令发起；HTTP 入口为只读。

M0 验证了 Eino 并发图、ADK 恢复、官方 MCP、OpenAI 兼容适配器的固定 HTTP 响应和受限镜像。M1 验证了 A15 的收盘边界、A20 的快照缺失、A26 的多资产与日内重启。迁移和账户行锁在 PostgreSQL 17.6 上执行。重复导入、证据内容更新、哈希损坏和同一时点的冲突快照均有断言。[M0 验证](../verification/M0.md) · [M1 验证](../verification/M1.md)

本次没有真实模型、签名 Testnet 账户、付费新闻或委托结果。真实世界新闻与行情的连续时点样本尚未积累。完整 M0、M1 Gate 保留 BLOCKED；M2 至 M7 保留 NOT_RUN。账户、模型和预算均无须粘贴到仓库或聊天。

最小待验任务是 M0-T02 的真实模型协议及费用核验，以及 M0-T03 的只读 Testnet 核对。项目负责人开放对应条件后可分别执行，记录版本、时钟、原始错误分类与费用。在继续离线开发的情形，下一份独立工作包可准备 M2-T01 的 FakeBroker 故障夹具，保留跨进程外部效果和已成交 ClientOrderID 可再次受理的样本。进入交易实现仍按[里程碑](../milestones.md)的前置 Gate 判断。
