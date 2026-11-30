# 有界回放运行与故障操作

在支持容器 CPU、内存与 PID 限额的 Linux/amd64 Docker 主机上，从本分支仓库根目录运行。Go 工具链固定为 1.27.4。首次准备下载锁定依赖。[安装环境](install-recovery.md)

```sh
git clone --branch codex/m7-bounded-operations https://github.com/lz0755/fin-agent-go.git
cd fin-agent-go
make prepare
make test-bounded-run
```

`make test-bounded-run` 使用单独的临时 PostgreSQL 和 Unix socket。观察从业务动作开始前计时，共 60 秒。前 45 秒允许执行冻结协议中的操作，随后对该账户、交易所及计算作业持续取样。包括开窗和收窗在内应有 31 个样本。脚本会在启动前将协议复制到独立运行目录。[预先登记的参数](../evals/fixtures/bounded-operations-v1.json)

| 操作 | 运行时核对 |
| --- | --- |
| 两次研究 | 固定模型先完成一次单 Agent 研究，再在双 Agent 研究的反方调用已预留时取消。读回各次实际调用、Token、有用量回报及按预留估计的费用，核对研究未产生审批或订单。 |
| 一笔模拟委托 | 模拟操作员通过鉴权接口确认冻结版本。下单回复丢失后，先记录未知意图及完整预留。按原客户端订单号查回交易所订单。 |
| 断线、成交与重启 | 切断真实回放 WebSocket，独立读取接口仍可用。断线时产生一笔部分成交。核对成交费用及保留预留，再恢复订阅，强制终止对账进程并通过新进程复核原单。 |
| 撤单与对账 | 只允许撤销已经映射到原意图的剩余挂单。确认撤单后，须取得匹配的新鲜账户观察，才能释放剩余预留。 |
| 计算与回收 | 使用专用固定镜像取消真实运行中的作业。强制终止计算进程后观察遗留容器，再用原运行目录重启执行器。核对容器、输入目录、作业回执以及下一次健康计算。 |

每次生成 `bin/bounded-runs/run-*/protocol.json`、`go-test.jsonl`、`run.log` 和 `report.json`。报告记录运行提交、时间戳、单调时钟偏移、每次研究、每笔外部效果、故障顺序与收窗状态。`observed_ms` 包含收窗读取用时。`services_stopped_ms` 另记收窗后对账进程和操作页面停止的时点，`fixture_cleanup` 记录临时 PostgreSQL 容器与 socket 目录的回收核对。`actions_closed_ms` 是最后一个预定操作完成的时间。`held_usdt` 是取样时未决效果占用的资金。模型的 `accounted_nusd` 采用本地夹具价格，1,000,000,000 纳美元等于 1 美元。

超时、采样缺口、费用或委托越界、隔离不可用、证据缺失、清理失败或测试跳过都会使验收返回非零。提前停止的运行保留部分事件，缺失的收窗结果在 JSON 中为 `null`。外部付费上限为 0，本窗口只验证固定回放负载。[冻结任务](tasks/M7-T02.md)
