# M3-T03 作业与回收交接

固定计算执行器已接入 PostgreSQL 迁移 019。每次提交产生独立 `run_id`。同一私有 socket 可读取最近或指定运行、请求精确取消并查看待处理的清理失败。只有 `SUCCEEDED` 且 `cleanup_status=CLEAN` 的记录会提供指标。先运行 `bin/fin-agent -config deploy/replay.json migrate`，再从原运行目录启动 `bin/compute-executor`。[运行示例、状态和恢复步骤](../compute-jobs.md)

M3 的 A16、A17、A19、A20、A21 已通过离线验收。A17 验证超时、取消和断开后的真实容器退出、挂载目录回收及下一作业。A20 使用实际进程 SIGKILL，观察遗留容器、重启清理、执行器停机时的 30 秒受信任时限和归档丢失。归属不同部署的活跃容器持续运行。本机 rootless Docker 已验证缺少 cgroup 委派时的拒绝，以及已创建容器和未索引输入的恢复；运行中隔离与真实终止证据来自支持 cgroup 的 CI。[逐项证据](../verification/M3-T03.md)

下一离线工作包是 **M3-T04 资源故障与计算服务集成**。沿用正式执行器和独立测试镜像验证 A18 的持续输出与内存超限，记录失败原因、资源真实回收和故障后的正常计算。结合 A16–A21 重新判断 M3 的离线部分及完整前置条件。[M3 验收索引](../verification/M3.md)

完整 M0–M2 按负责人选择保留真实模型、外部新闻和 Testnet 验收。完整 M3–M7 为 NOT_RUN。[里程碑](../milestones.md)
