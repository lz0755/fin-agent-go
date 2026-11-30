# M3 固定计算沙箱交接

M0–M3 的可独立运行部分已完成。M3 的 A16–A21 全部离线通过。M3-T04 补上持续输出、真实内存超限、原始失败回执、同时运行的健康作业以及故障后的正常计算。各实例销毁后已从 Docker 和输入目录分别复查。[M3 阶段证据](../verification/M3.md) · [A18 实测](../verification/M3-T04.md)

已有回放部署先运行 `bin/fin-agent -config deploy/replay.json migrate`。从原私有运行目录启动 `bin/compute-executor`，再用 `bin/fin-agent -config deploy/replay.json compute-indicators SOCKET JOB_ID DATASET_ID` 提交。`SOCKET` 取 `executor.sock` 的绝对路径。生产 CLI 校验同一运行的回执、归档与结果，从该次回执可查询挂载文件身份、退出原因、资源读数和清理结果。[操作说明](../compute-jobs.md)

准备好锁定依赖后，`make test-sandbox` 在有完整 cgroup 委派的 Linux Docker 上复现整个 M3。本机 rootless Docker 能验证迁移、配额无法执行时的拒绝行为和部分回收。资源故障与进程生命周期的真实验收在 Ubuntu CI 上完成。[验收命令与边界](../verification/M3-T04.md)

下一离线工作包是 **M4-T01 正式只读 MCP 工具**。绑定服务端账户、环境和 as_of，封装已验收的行情、新闻、账户和固定指标读取，覆盖输入 Schema、返回大小及越权拒绝。完整 M0–M3 等待项目负责人保留的外部条件和前置 Gate，M4–M7 为 NOT_RUN。[计划书 M4](../project-plan.md#147-m4-单-agent-基线) · [里程碑](../milestones.md)
