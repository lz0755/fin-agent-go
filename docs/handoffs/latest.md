# M3-T02 固定容器作业交接

回放环境启动 `bin/compute-executor` 后，可在私有 Unix socket 上提交已归档 DatasetID、固定工具、参数和截止时间。两个计算名额各自使用一个只读 Parquet 输入，Go 分别复核原始归档与实际挂载文件的 SHA-256。已有 M1 样本经正式入口返回 RSI 100、布林带中轨 59990.5，两次从同一归档生成的 Parquet 哈希一致。[启动与提交示例](../compute-jobs.md)

M3 的 A16、A19 和 A21 离线验收通过。A19 在具备 cgroup 委派的 Linux runner 上实测容器内权限与限额。当前本机 rootless Docker 无法实施这些限额，同一请求在本机得到 HTTP 503、`JOB_ISOLATION_UNAVAILABLE`。A21 覆盖进程退出码为 0 的截断 JSON、NaN、数值溢出和错绑哈希。[逐项证据](../verification/M3-T02.md) · [阶段索引](../verification/M3.md)

下一离线工作包为 **M3-T03 超时、取消与资源回收**。从本包的工作器、私有输入目录和容器标签接入持久的作业状态与 `cleanup_status`。使用独立有限期的清理 context 记录 kill、wait、remove 结果，复查真实容器已退出，通过重启恢复遗留任务，并验证下一份归档仍可正常计算。A17 与 A20 的执行器重启场景待验收，A18 资源故障归 M3-T04。[计划书 `14.6](../project-plan.md#146-m3-固定计算沙箱)

M0–M2 已交付的离线工作包保留验证记录，完整 Gate 继续等待真实模型、新闻录制和 Testnet 有界验收。负责人已选择先完成离线阶段。完整 M3–M7 为 NOT_RUN。[里程碑](../milestones.md)
