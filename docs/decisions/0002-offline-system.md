# 离线版本的进程、状态与恢复决定

本记录描述 M7 交付分支实际运行的单机、单用户、单现货账户回放架构。Go 1.27.4 编译服务和工作进程，Vue/TypeScript 静态资源随 Go 服务嵌入。Go、Eino、MCP、PostgreSQL、Python 镜像和 wheels 的锁定版本见[基础决定](0001-foundation.md)。

| 决定 | 原因和可观察结果 |
| --- | --- |
| 研究从已绑定的快照读取 | `fin-agent` 把研究命令交给同目录的 `fin-research-worker`。固定 MCP 工具只读取服务器绑定的账户、时点与快照，可请求固定指标。单 Agent 或情报/反方两支共用一次研究的预算。报告保留分歧、来源、错误及已经发生的费用。研究中断和恢复使用研究标识。[工具契约](../research-tools.md) · [双 Agent 汇总](../dual-research.md) |
| 人工批准绑定一版可复核的提案 | 前端通过认证的本机操作服务修改或确认指定版本。最终复核后，同一 PostgreSQL 事务写入审批、唯一意图、预留、outbox 和审计。委托用精确十进制量化，人工批准的版本和哈希可重读。[研究到审批](../research-approvals.md) · [提案契约](../proposal-contract.md) |
| 只有取得持久发送权的单个进程可以提交 | 回放演示用 `replay-demo` 驱动既有发送器和独立交易所账本。取得 `READY → DISPATCHING` 的提交权后最多尝试原委托一次。回复不确定时进入 `SUBMISSION_UNKNOWN`，按原标识查询。外部委托状态、成交费用、撤单请求与意图分别持久化。[发送契约](../replay-sender.md) · [成交账本](../replay-fills.md) |
| 计算交给本机 Unix socket 后的独立执行器 | `compute-executor` 将核验过的 DatasetID 变为专属输入，在固定镜像内以非 root、只读根文件系统、禁网和强制限额运行。每次尝试都有 `run_id` 和清理回执。重启从持久日志、容器标签与目录核对归属，清理未确认时暂停新作业。[固定程序与隔离](../compute-jobs.md) |
| 数据库和文件快照共同恢复 | 应用库保存账户周期、审批、预留、成交与研究。行情/新闻文件由内容哈希标识，模拟交易所独立保存已发生的外部效果。旧备份导入新的空库时，运行目录的 `RECOVERY_REQUIRED` 和库内隔离共同冻结旧意图。之后从原交易所账本重建映射。[恢复顺序](../replay-backup.md) · [安装与恢复证据](../verification/M7-T01.md) |

`serve` 提供持久回放的只读 HTTP 入口。临时操作台由 `serve-operator` 加载独立操作令牌并经同一审批和发送路径操作。`integration_testnet` 保留显式采集入口，模式、交易所和账户由服务端绑定。该交付分支的外部运行条件及实际测量见[运行手册](../operations/README.md)和[验收范围](../operations/results.md)。
