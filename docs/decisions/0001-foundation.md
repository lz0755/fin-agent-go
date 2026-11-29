# M0 范围与依赖决定

项目按单机、单账户、USDT 计价运行。本阶段生产入口只有数据采集和本机只读服务。用户指定 Go 1.27，并选择优先验收离线部分。

## 依赖与运行边界

| 组件 | 锁定版本或标识 | 本阶段用途 |
| --- | --- | --- |
| Go | `go 1.27.0`、`toolchain go1.27.4` | Linux/amd64，编译、测试和 vet |
| Eino | `v0.9.23` | Graph 并发获取两支固定研究结果，ADK 在汇总后保存研究状态 |
| Eino OpenAI 兼容适配器 | `v0.1.13` | 本地 HTTP 固定响应验证 WithTools、工具消息、结构化 JSON 和 usage |
| 官方 MCP Go SDK | `v1.8.0` | 内存传输、固定工具、输入 Schema、错误结果 |
| pgx、decimal | `v5.7.6`、`v1.4.0` | PostgreSQL 事务、精确十进制运算 |
| PostgreSQL | `17.6-bookworm`，索引 digest `sha256:f3bd19c606e442c3d7bdfa8002e03fe260a1023351e0ea4598032022b68dd6e3` | 部署和集成测试使用同一镜像 |
| Python 基础镜像 | `3.13.7-slim-bookworm`，索引 digest `sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d` | 固定布林带程序 |
| Python 数值依赖 | NumPy 2.3.3、Pandas 2.3.2、PyArrow 21.0.0 | CPython 3.13 的 linux/amd64 wheels 含依赖与 SHA256 锁 |
| 模型与提示词 | `fixture-model-v1`、M0 固定测试消息 | 本地协议样例。真实 Provider、模型 ID 与费率待指定 |

Go 模块与校验和保存在 `go.mod` 和 `go.sum`。Sonic v1.15.0 在 Go 1.27 上选择其标准库 JSON 回退路径。已在这个组合上验证 MCP、适配器及 checkpoint 的序列化和恢复。指标容器每次按构建输出的本机 image ID 启动，实际 ID 见验证记录。基础镜像与 wheels 在依赖准备期取得，镜像内安装和探针执行均禁网。

## 研究、审批与订单的状态契约

| 对象 | 标识和状态 | 写入方和生效边界 |
| --- | --- | --- |
| 研究 Checkpoint | workflow_version、CheckPointID、InterruptID | M0 样例仅挂起或读回合并后的研究事实。PostgreSQL 存储 ADK 序列化状态 |
| 业务提案与审批 | ProposalID、version、account_epoch、payload_hash。提案可为 PENDING_APPROVAL、SUPERSEDED、APPROVED、REJECTED、EXPIRED | M2 实现审批绑定、归属与原子复核 |
| 本地订单意图 | READY、DISPATCHING、SUBMISSION_UNKNOWN、ACKNOWLEDGED、REJECTED、ABORTED | M2 由唯一 sender 竞争持久发送权，未知结果只核对 |
| 外部订单 | NEW、PARTIALLY_FILLED、FILLED、CANCELED、EXPIRED、REJECTED | M2 按 Broker 事实记账，撤单请求和成交另记 |
| 账户视图 | 服务端绑定 mode、account_id、epoch 和 portfolio_version | M1 保存快照和基线。余额或挂单变化推进组合版本 |

固定工具集合没有下单或撤单入口。实盘、第二 Broker、Warm Pool、任意代码、长期记忆、多发送器和自动止损均列入计划书后续范围。

## 运行层级与费用

A 层使用冻结夹具、本机回环服务、私有 Unix socket PostgreSQL 和禁网指标容器。运行回放时数据库连接及其备选地址只接受本机。B 层只允许指定的真实模型端点。C 层使用指定 Testnet 账户和有界委托许可。组合演示独立记录。本次 B、C 和组合演示均保留，测试入口不会启用这些调用。

当前自动检查的真实模型、搜索、委托调用额度均为 0。后续研究预算采用计划书 §6.4 的上限：同时研究 2 个，每子 Agent 最多 3 次模型和 4 次工具，每轮合计 8 次模型、12 次工具、30,000 Token、120 秒。模型前预留、调用后按 usage 修正及日/月费用账本归属 M4。M1 的命令行新闻采集一次只请求 1 次 basic 搜索、最多 3 条结果，真实搜索成本及每日许可由操作者在启用前确认。

## 未决事项

| 事项 | 负责人 | 完成条件 |
| --- | --- | --- |
| 真实模型可用性 | 项目负责人指定端点、模型和预算，开发者验证 | 固定快照执行一次有界工具调用与 JSON 输出，保留 usage、费率及实际费用 |
| Testnet 只读能力 | 项目负责人绑定只读账户，开发者验证 | 指定 UID、查询余额与开放订单，确认候选交易对规则、报价时钟和响应分类 |
| 首批真实新闻与行情 | 采集操作者 | 在允许的时间窗保存首次实际观察、来源、原始响应和哈希；恢复持续采集前确定磁盘配额、保留期和费用 |
| 交易与容器生命周期验收 | 后续里程碑负责人 | 按计划书依赖进入 M2、M3，分别运行订单恢复和容器故障矩阵 |
