# fin-agent-go

**2026-12-13 评审修复** 覆盖回执核对、行情变动、发送器重启、旧挂单可见性和运维。请从当前源码构建，或选用对应 CI 的 `fin-agent-go-review-linux-amd64`。下方归档的 `offline-v1` 保留原有程序。[修复版运行说明](docs/operations/review-repairs.md) · [回归记录](docs/verification/review-2026-12-13.md)

这是一个使用 Go 1.27.4 的单机现货投研与模拟盘系统。单 Agent 或情报、反方两个 Agent 从冻结数据生成带来源的报告。操作员可以审阅分歧、修改并批准指定版本的提案，随后查回模拟委托、成交、撤单和剩余预留。

**离线交付版 `offline-v1`** 已固定应用源码、快照、迁移与原始 CI 工件，可下载 Linux/amd64 程序或克隆独立源码包。外部验收与独立研究签核保留。[下载与复验记录](docs/verification/M7-T04.md) · [交付包与启动方法](releases/offline-v1/README.md) · [最终验收决定](releases/offline-v1/GATES.md)

## 从哪里开始

在 Linux/amd64 上检出当前交付分支。依赖准备需要 Go 1.27.4、Node.js 24、Python、Make 和 Docker。完整研究演示还需要本机浏览器及可强制执行的容器资源限额。[环境与配置](docs/operations/README.md)

```sh
git clone --branch codex/m7-release-inventory https://github.com/lz0755/fin-agent-go.git
cd fin-agent-go
make prepare
```

| 目标 | 入口 |
| --- | --- |
| 第一次演示 | `make demo-replay` 自动走完双 Agent 研究、人工批准、撤单和人工拒绝。[逐步演示](docs/controlled-demo.md) |
| 日常操作和恢复 | 选择临时操作台或持久只读回放库，按手册配置、启动、停机、重启，处理未知订单、熔断及旧备份。[运行手册](docs/operations/README.md) |
| 理解架构 | 查五个固定研究工具、人工审批边界、唯一发送器和固定计算执行器。[当前架构决定](docs/decisions/0002-offline-system.md) |
| 查验交付范围 | 读取真实测量的费用、时延、订单及清理结果。真实模型、新闻与 Testnet 保留，独立研究签核 0/24。[实测和待验条件](docs/operations/results.md) · [里程碑](docs/milestones.md) |

## 运行本机操作台

```sh
make prepare
make demo-console
```

在本机打开 `http://127.0.0.1:8080/console/`，用终端提示的私有文件中的令牌登录。演示初始净值为 1,000 USDT，关闭时回收临时账户和数据库。要自动复现浏览器操作，可运行 `make web-check`。[操作手册](docs/operator-console.md) · [离线验收](docs/verification/M2-T06d.md)

使用 `make demo-research-console` 可以打开带两份冻结研究的同一操作台。在「研究工作台」查看情报与反方进度、分歧、新闻来源和指标，或从符合条件的研究生成确认卡。刷新后可沿原编号查询研究、审批与订单状态。[研究工作台运行手册](docs/research-console.md)

执行 `make demo-replay` 可在两套独立的临时回放环境中，重演人工批准后一笔委托的受理、撤单和预留释放，以及人工拒绝后的零订单结果。终端分别输出发送器调用和独立模拟交易所计数。[完整演示步骤](docs/controlled-demo.md)

## 运行离线验收矩阵

执行 `make test-matrix` 可一次运行完整离线集成，逐项查看 A01 至 A26 的断言、已执行的子测试、原始事件和失败原因。每次运行独立保存交易所订单和发送器计数。[运行与查证](docs/regression-matrix.md)

执行 `make test-corpus` 可重放 24 份完整研究快照与 30 个分类来源诱导样本。每次运行均生成逐例报告和原始证据，开发集与冻结集按事件隔离。[样本与核对步骤](docs/research-corpus.md)

运行 `make test-agent-comparison` 可在同一批快照上对照单 Agent 与双 Agent，查看每例的实际调用、费用、证据支持率、终态耗时和独立风控误拒。[评测协议](docs/agent-comparison.md) · [对照结果](docs/verification/M6-T03.md)

运行 `make test-performance` 可测量研究时延、订单提交与未知结果恢复时间，并按作业查阅排队、内存及容器回收记录。[测量口径与复现命令](docs/performance.md) · [实测报告](docs/verification/M6-T04.md)

运行 `make test-install-recovery` 可从两个已提交版本重新编译，在独立空库中演练首次启动、旧库升级与同版本共同恢复，并复核 A20、A25。[安装与恢复演练](docs/install-recovery.md)

运行 `make test-bounded-run` 可在 60 秒的回放窗口中观察研究取消、订单断线与部分成交、进程重启和容器回收。窗口参数、委托范围和费用上限在运行前固定。[运行方法与停止条件](docs/bounded-operations.md)

## 调用只读研究工具

`bin/fin-agent serve-research-mcp` 提供已收盘 K 线、报价、归档新闻、账户快照和固定指标五个 MCP 工具。研究截止时间、账户和可用快照由服务端绑定。运行 `make test-research-tools` 可通过官方客户端复现历史读取、权限和计算结果。仓库附带可直接用于 24 根 BTCUSDT 回放夹具的绑定文件。[启动示例与工具参数](docs/research-tools.md)

`bin/fin-agent verify-news-citations` 在本地重新核验研究引用，可区分当时录制、档案支持的版本和事后重建。`make test-evidence-replay` 复现归档丢失、同一网址改稿、回执范围和旧库升级。[核验一条引用](docs/research-evidence.md#复现一次引用)

## 运行单 Agent 研究

`bin/fin-agent run-research` 将冻结快照、只读 MCP 工具和模型响应夹具接入同一研究循环。仓库示例会核验新闻引用并给出 `NO_ACTION`。用 `research-run` 查回每次调用及费用，用 `cancel-research` 取消运行中的任务。`make test-single-agent` 可复现并发预算、进程中断和固定计算。[运行示例与费用口径](docs/single-agent.md)

`bin/fin-agent research-report RUN_ID` 将报告中的数值和引用核对到原始观察。认证接口支持查询当前研究并从上次事件编号续传。仓库冻结了方向、无行动、证据不足、过期和调用失败五种样本，可用 `make test-research-reports` 复现。[查看报告与进度](docs/research-reports.md) · [样本清单](evals/fixtures/research-baseline-v1/manifest.json)

## 运行双 Agent 研究

`bin/fin-agent run-dual-research` 将同一份行情、账户和固定指标交给情报与反方两个并发分支。冻结样例中两路意见分别为 `BUY` 与 `NO_ACTION`，报告保留双方理由，汇总为 `NO_ACTION`。用 `research-report` 查各分支证据、缺失项和提案预检资格，用 `make test-dual-agent` 复现分歧、A23 和进程中断。[双 Agent 运行示例](docs/dual-research.md)

两路研究方向一致、证据齐备后，操作员可以输入 USDT 金额，生成可审阅的限价提案。用 `make test-research-approval` 复现从研究到人工审批的流程，包括修改金额、进程重启和模拟交易所受理后丢失回包。[研究审批运行手册](docs/research-approvals.md)

## 计算固定指标

执行器从已归档的 DatasetID 生成独占 Parquet 输入，在一次性容器里计算指标。启动执行器后，用 `bin/fin-agent -config deploy/replay.json compute-indicators SOCKET JOB_ID DATASET_ID` 提交回放作业。`SOCKET` 使用私有 Unix socket 的绝对路径。成功输出含 `run_id` 和已按归档、文件哈希及该次运行核对的指标。`make test-sandbox` 验证数值、隔离、实际内存超限和故障回收。[提交作业与错误码](docs/compute-jobs.md)

`make test-indicators` 可在本机核对数值与坏输入。完成 `make prepare` 后，运行 `make probe-indicators` 可从真实归档计算 Wilder RSI 14、20 周期布林带和 20 个对数收益的波动率。已有回放数据集可用 `bin/capability compute-indicators deploy/replay.json DATASET_ID` 直接计算。[运行方法和预热规则](docs/fixed-indicators.md) · [A16 验收](docs/verification/M3-T01.md)

## 从干净环境运行验收

开发环境使用 Linux/amd64、Go 1.27.4、Node.js 24、npm、GNU Make、Python 3（含 pip）和支持 BuildKit 的 Docker Engine。浏览器验收需要本机 Chrome 或 Chromium。常驻开发数据库使用 Docker Compose v2。

```sh
make prepare
make check test-offline probe-image
```

`prepare` 安装锁定的 npm 包，下载 Go 模块、PostgreSQL 镜像和按哈希校验的 Python wheels，再构建本机指标镜像。第二条命令编译前端和 Go 程序，运行测试与 vet，在禁网 PostgreSQL 容器中验证事务，并在新进程恢复研究和账户。独立的十进制估值断言、指标金标准和测试数量会显示在终端。离线验收自行创建和回收临时数据库，日常开发数据库不参与。

`make test-offline` 还会建立独立的模拟交易所账本，运行受理后断连、进程终止、延迟查单、部分成交和已成交 ID 再用的样例。[Broker 契约](docs/broker-contract.md)

同一命令会用两个独立 PostgreSQL 会话竞争修改和确认提案，输出胜出版本、审批、意图、预留、outbox 与审计行数。进程故障样例在数据库提交后截断客户端回包，用新进程重复确认并核对同一意图。验收使用固定风控输入和临时数据库。[审批事务验证](docs/verification/M2-T02b.md)

运行 `make probe-capacity` 可单独复现两个不同提案竞争现金、敞口或可卖数量。输出显示第二笔实际读到的组合版本、剩余额度、拒绝原因和最终预留笔数。样例还覆盖已知挂单与本地预留的去重、未知卖单及拒绝决策的事务回滚。[回放额度政策](docs/replay-capacity.md)

运行 `make probe-drawdown` 可复现日内亏损达到 5% 后的账户状态。输出包括首次触发净值、反弹和重启后的买入结果、已释放的未发送买单金额，以及仍占用额度的委托。账户 CLI 和只读 API 均可查看触发依据。[熔断契约](docs/replay-drawdown.md)

运行 `make probe-sender` 可在持久 FakeBroker 上重复投递同一审批事件十次，也可在发送权落盘后或交易所受理后终止进程。输出分别列出应用主动提交次数、交易所接收次数、实际外部订单数，以及重启查单后的状态和预留。[发送契约](docs/replay-sender.md) · [验收记录](docs/verification/M2-T04a.md)

运行 `make probe-reconciliation` 可复现未决订单的退避查单、超过 60 秒的人工核对提示以及真实命令行进程重启。已有回放账本可用 `bin/fin-agent reconciliation` 或 `GET /api/reconciliation` 查看未决数量、预留、上次结果和下次查询时间。[运行说明](docs/replay-reconciliation.md) · [验收记录](docs/verification/M2-T04b.md)

运行 `make probe-fills` 可复现部分成交的预留变化、同号成交去重及停机恢复。用 `bin/fin-agent fills` 或 `GET /api/fills` 可查看回放账户的逐笔成交、实际费用、各资产净变动和剩余预留。[成交账本](docs/replay-fills.md) · [验收记录](docs/verification/M2-T05a.md)

运行 `make probe-cancels` 可复现部分成交与撤单竞争、撤单回包丢失、日内熔断和真实进程恢复。`bin/fin-agent orders` 可查看原意图、交易所委托、撤单结果及剩余预留。[撤单命令](docs/replay-cancels.md) · [验收记录](docs/verification/M2-T05b.md)

运行 `make probe-stream` 可复现订单流断线、成交通知漏发及重连补采。用 `bin/fin-agent reconciliation` 可查看最后一次连接状态、已落盘游标与独立账户核对结果。[运行说明](docs/replay-stream.md) · [A12 验收](docs/verification/M2-T05c.md)

运行 `make probe-restore` 可复现旧备份中订单仍为 READY、交易所已经成交的场景。演练会用 `pg_dump`、`pg_restore` 恢复数据库与快照，并核对恢复期间的实际提交次数。[备份与恢复命令](docs/replay-backup.md) · [A25 验收](docs/verification/M2-T06a.md)

运行 `make probe-resume` 可复现同一账户周期内的熔断恢复。样例包括恢复后再次触及阈值、四个并发确认得到同一回执、部分成交卖单保留剩余预留，以及真实 HTTP 服务重启后按操作键查询。[恢复命令与 API](docs/replay-drawdown.md#同一周期内恢复增仓资格)

运行 `make probe-epochs` 可复现账户换期。两个周期各自在 BTCUSDT 使用订单号 1 和成交号 1，命令逐项验证旧单预留、开账净值、期间盈亏和迟到消息。已有回放账本可用 `epoch-status` 和 `epoch-audit` 查看换期及历史记录。[换期操作手册](docs/replay-epochs.md) · [A14 验收](docs/verification/M2-T06b.md)

## 预览订单提案

```sh
make probe-proposal
```

该命令只读取仓库内的固定输入。样例把 BTC 买入限价规范为 60123.05 USDT，首版数量为 0.00425 BTC。把名义预算改为 345.707537499999999999 USDT 后，第二版数量为 0.0055 BTC，对应限价名义金额为 330.676775 USDT。命令会打印两版各自的到期时间与完整哈希。准备好 Go 依赖即可运行，无需数据库或账户凭证。[提案契约与冻结样例](docs/proposal-contract.md)

## 查看第一份回放

`deploy/replay.json` 默认使用回放账户 `paper-demo`。持久示例将 PostgreSQL 保存在 Compose 命名卷，行情和新闻快照保存在 `var/replay/snapshots`。按同一份配置重启后可读回首次导入的 35,000 USDT 净值。按顺序执行[配置、首次导入与重启](docs/operations/README.md#配置持久回放)。已有业务库的备份和恢复应同时核对转储与文件清单。[隔离恢复手册](docs/replay-backup.md) · [数据 API](docs/data-contracts.md)

## 工程入口

| 路径 | 用途 |
| --- | --- |
| `cmd/fin-agent` | 迁移、离线导入、只读服务、回放核对和撤单、显式采集 |
| `cmd/capability`、`internal/proposal`、`internal/analysis` | Eino 研究恢复样例、提案规范化与复核、固定指标探针与结果校验 |
| `internal/evidence`、`internal/store`、`internal/ledger` | 时点与十进制校验、文件归档、PostgreSQL 索引和账户估值 |
| `internal/broker`、`internal/replayclient`、`internal/testutil/fakebroker` | Testnet 只读协议、本机 Unix socket 回放客户端、独立的模拟交易所测试账本 |
| `integration`、`scripts`、`evals/fixtures` | PostgreSQL 断言、真实进程探针、可分发夹具 |

依赖版本、各阶段范围和交接分别见[基础决定](docs/decisions/0001-foundation.md)、[项目计划书](docs/project-plan.md)和[最近交接](docs/handoffs/latest.md)。
