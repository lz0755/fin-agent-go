# 离线安装、升级与共同恢复演练

在 Linux/amd64 上运行。准备 Go 1.27.x、Node.js 24、npm、Python 3.11 或更高版本、Git、GNU make、timeout、tar 和可强制执行 CPU、内存与 PID 限额的 Docker。CI 固定 Go 1.27.4、Node.js 24.11.1 和 Ubuntu 24.04。主机须能访问本机 Docker 并支持临时 Unix socket。首次准备需要网络和完整 Git 历史，演练使用本机已有依赖。

```sh
git clone --branch codex/m7-install-recovery https://github.com/lz0755/fin-agent-go.git
cd fin-agent-go
make prepare
make test-install-recovery
```

`make prepare` 下载 go.sum、package-lock.json 及 Python 哈希锁约束的依赖，准备 PostgreSQL 17.6 和固定计算镜像。演练再次验证 Go 模块与镜像 ID，从 HEAD 和历史提交 `03da2b108506e00d5a49540ddb8d36d5e3bd7341` 各自导出干净源码，用空的 Go 编译缓存起步，分别进行 npm 离线安装并构建前端及程序。两个版本共享本次编译产生的中间缓存。浅克隆须先在准备阶段取回历史提交。未提交的文件不会进入这两个安装目录。

| 环节 | 实际操作与通过条件 |
| --- | --- |
| 首次启动 | 新建无外网的 PostgreSQL。在空应用库上迁移、导入冻结行情和新闻，启动真实 HTTP 服务，读取健康、账户和两类快照，并正常停机。新进程恢复研究中断，账户基线与净值变化可查。 |
| 版本升级 | 用历史程序执行 001–024 迁移、导入快照并中断一次研究。当前程序在同一库应用 025 后再执行一次迁移。逐条核对旧迁移名称、SQL 摘要与应用时间，核对账户、净值、两份快照和旧研究检查点。 |
| 同版本共同恢复 | 用当前程序备份已升级的库，核对清单、数据库转储及两份快照摘要。移开演练源快照后，用同一套当前程序恢复到另一空库和新目录，重读源账户、恢复账户与恢复文件。要求数据库及部署标记均生效，恢复状态为 ISOLATED。恢复库的组合风险版本递增一次，重试后保持。源库版本、两侧账户周期和余额保持原值。 |
| A20 | 复跑冻结矩阵中的全部三项测试，实际终止计算进程，确认遗留作业回收、独立工作进程受保护、固定超时生效，丢失旧快照时拒绝替代数据。 |
| A25 | 独立模拟交易所保留备份时点之后的成交。核对冻结旧 READY、原预留、手续费、接收次数与恢复端提交次数。另测导入中断、快照遗失与破损、非空目标、损坏转储、旧版本迁移与审批兼容。 |

每次输出写在独立的 `bin/install-recovery-runs/run-*/`。`report.json` 记录源码提交、Git 树、实际工具版本、镜像与程序摘要，并为启动、各测试组及升级恢复分别记录结果。`go-test.jsonl` 是 Go 原始事件，`build.log`、`startup.log` 和 `regression.log` 保留命令输出。指定测试缺项、跳过、构建失败或容器不能强制资源限额时，命令返回非零。所有数据库、快照及服务目录均由探针新建，结束时清理。CI 的 `offline-install-recovery` 工件提供同一组文件。[恢复命令与隔离状态](replay-backup.md) · [冻结矩阵](regression-matrix.md)
