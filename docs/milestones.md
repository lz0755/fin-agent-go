# 里程碑状态

已验证 M0、M1 的独立离线工作包，以及 M2 的 Broker 夹具、提案版本、审批事务和回放额度风控。项目负责人选择先完成离线阶段，保留外部验收。各阶段依赖见[计划书 §14](project-plan.md)。

| 阶段 | 完整 Gate | 当前证据与待办 |
| --- | --- | --- |
| M0 | BLOCKED | A 层框架、协议和镜像探针通过。真实模型和 Testnet 只读能力保留。[验证](verification/M0.md) |
| M1 | BLOCKED | A15、A20 快照、A26 账户底座断言通过。前置 M0、真实录制和账户核对仍待验收。[验证](verification/M1.md) |
| M2 | NOT_RUN | M2-T01、T02a、T02b、T03a 已通过独立离线验证，包括并发审批、回滚恢复和 A02 账户额度竞争。前置 M1 待验。[验证](verification/M2.md) |
| M3 | NOT_RUN | 等待 M1；固定指标与独立参考样本归本阶段 |
| M4 | NOT_RUN | 等待 M3；单 Agent、正式 MCP 和冻结模型基线 |
| M5 | NOT_RUN | 等待 M2、M4；多 Agent 与审批控制台 |
| M6 | NOT_RUN | 等待 M5；故障、研究质量与成本评测 |
| M7 | NOT_RUN | 等待 M6；安装、恢复与有界运行验收 |

| 任务 | 状态 | 证据 |
| --- | --- | --- |
| [M0-T01 工程骨架](tasks/M0-T01.md) | DONE | 编译、格式与 CLI |
| [M0-T02 编排与模型适配](tasks/M0-T02.md) | BLOCKED | 本地协议和新进程恢复已通过，真实模型待验 |
| [M0-T03 Broker 与容器](tasks/M0-T03.md) | BLOCKED | 本地只读协议、固定镜像已通过，真实账户待验 |
| [M0-T04 初版契约](tasks/M0-T04.md) | DONE | 版本、状态、预算、负责人和退出条件 |
| [M1-T01 快照仓储](tasks/M1-T01.md) | DONE | 并发发布、回读、损坏与缺失 |
| [M1-T02 行情与新闻](tasks/M1-T02.md) | BLOCKED | 冻结数据及采集器就绪，真实录制保留 |
| [M1-T03 账户与基线](tasks/M1-T03.md) | BLOCKED | 账本与跨进程断言通过，真实账户核对保留 |
| [M1-T04 只读 API](tasks/M1-T04.md) | DONE | 鉴权、三类真实 HTTP 读取、模式隔离 |
| [M2-T01 Broker 契约与故障夹具](tasks/M2-T01.md) | DONE | 受理后断连、恢复查单、部分成交、乱序和已成交 ID 再用 |
| [M2-T02 提案版本与审批](tasks/M2-T02.md) | IN_PROGRESS | 版本、数据库互斥与原子审批事务已验。浏览器会话、CSRF 与完整风控接入待验 |
| [M2-T02a 提案版本与复核契约](tasks/M2-T02a.md) | DONE | 双版冻结载荷、整手精度、旧版引用、规则变更、到期与跨账本归属 |
| [M2-T02b PostgreSQL 审批事务](tasks/M2-T02b.md) | DONE | 并发修改和确认、重复确认、回滚、重启读取、组合版本与精确预留 |
| [M2-T03 风控事务与额度预留](tasks/M2-T03.md) | IN_PROGRESS | A02 回放额度检查已验。A13 持久熔断、操作限制与后续释放待验 |
| [M2-T03a 回放额度风控](tasks/M2-T03a.md) | DONE | 两个不同提案竞争额度，冻结金额、映射证据、结果未知与审计决策 |

A20、A26 只在各自已实施的子场景中计入通过。后续变更影响现有证据时，在验证记录标记 STALE 并复验。详见[最近交接](handoffs/latest.md)。
