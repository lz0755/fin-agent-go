# 单机回放运行手册

使用 2026-12-13 修复版时，请参阅[现有账本和发送器重启、每日备份与快照保留](review-repairs.md)。

## 选一个运行入口

从[仓库首页](../../README.md)检出交付分支，在仓库根目录操作。使用 Linux/amd64、Go 1.27.4、Node.js 24 和 npm、Python 3.11+（含 pip）、Git、GNU Make、GNU timeout、tar 和带 BuildKit 的 Docker。持久数据库需要 Docker Compose v2。自动页面演示需要 Chrome 或 Chromium，可用 `FIN_CHROMIUM_PATH` 指定程序。固定指标和完整研究演示需要 Docker 能强制执行 CPU、内存、swap 和 PID 限额。首次执行 `make prepare` 会联网准备锁定依赖，之后使用本机镜像、Go/npm 缓存及冻结数据。[版本决定](../decisions/0001-foundation.md) · [干净安装演练](../install-recovery.md)

| 想做的事 | 准备依赖后运行 | 数据及停止方式 |
| --- | --- | --- |
| 打开操作台，试用人工提案 | `make demo-console` | 初始净值 1,000 USDT。按终端提示从本机私有文件读取操作令牌。Ctrl+C 回收演示库。 |
| 查看双 Agent 分歧、确认卡和订单 | `make demo-research-console` | 两份固定研究。独立交易所的开户净值 56,000 USDT。默认页面 `http://127.0.0.1:8080/console/`，Ctrl+C 结束。 |
| 自动走完人工批准、撤单和拒绝 | `make demo-replay` | 真实浏览器分别操作两个独立临时环境中的回放账户。批准路径产生 1 笔挂单，拒绝路径产生 0 笔订单。见[逐步演示](../controlled-demo.md)。 |
| 留存数据供下次启动 | 按下文运行 Compose 和 `bin/fin-agent serve` | 独立的持久回放库，初次导入净值 35,000 USDT。`serve` 提供只读 API。 |
| 复跑断线、部分成交、取消和进程重启 | `make test-bounded-run` | 60 秒观察窗，输出 `bin/bounded-runs/run-*/report.json` 和原始 Go 事件。[协议与停止条件](../bounded-operations.md) |

## 配置持久回放

新建部署时执行一次。初始化器从仓库的空值模板生成独立的数据库密码和读取令牌，以 0600 权限保存到当前目录的 `.env`。若此文件已存在，命令退出并保留原内容。已有数据库继续使用最初的本地凭据。[配置模板](../../.env.example) · [初始化器](../../scripts/init-replay-env.py)

```sh
python3 -I -B scripts/init-replay-env.py
```

每次打开新的运行终端，在仓库根目录加载同一份文件。默认数据库端口为 5432。要改端口，可在加载前执行 `export FIN_DB_PORT=55432`，Compose 端口和应用连接串会同时使用该值。

```sh
set -a
. ./.env
set +a
```

| 输入 | 使用者及作用 |
| --- | --- |
| `FIN_DB_PASSWORD`、`FIN_DB_PORT`、`FIN_DATABASE_URL` | Compose 为本机命名卷启动 PostgreSQL 17.6。Go 程序使用同一端口的本机连接串。保留原 Compose 项目名以重新接回原卷。[Compose 配置](../../deploy/compose.yaml) |
| `FIN_API_TOKEN` | `serve` 的 Bearer 读取令牌。`serve-operator` 另外要求不同的 `FIN_OPERATOR_TOKEN`，独立 MCP 服务使用 `FIN_MCP_TOKEN`。这些 HTTP 令牌各至少 32 字节。临时操作台会自行生成本次所需令牌。[操作台登录](../operator-console.md) · [MCP 启动](../research-tools.md) |
| `mode`、`account_id`、`owner_id`、`listen`、`snapshot_dir` | 默认回放账户 `paper-demo`、操作员 `local-operator`，监听 `127.0.0.1:8080`，快照写入 `var/replay/snapshots`。服务端校验模式和回环监听地址。自定义文件通过 `bin/fin-agent -config FILE 命令` 加载。[回放配置](../../deploy/replay.json) |
| 研究绑定和预算 | 示例绑定指定 BTCUSDT、账户周期、截止时间、五个固定工具以及行情和新闻快照 ID。预算逐层限制调用次数、Token、期限和日/月记账费用。每次独立研究使用新的 `run_id`。[绑定](../../deploy/research-replay.json) · [预算](../../deploy/research-budget.json) · [研究命令](../dual-research.md) |
| `integration_testnet` | 样例中的账户 ID 是占位值。现有外部读取入口是显式的行情、账户和新闻采集。研究到审批、提交和撤单的交付路径运行在 `replay`。外部条件与验收状态见[待验清单](results.md#待验条件)。[模式样例](../../deploy/testnet.json) |

## 启动、读回和停止

先完成依赖准备并加载 `.env`。以下命令启动持久库，在空库创建表并导入一份可分发的夹具。`dataset_id` 和 `news_id` 标识这次写入的两份快照。

```sh
docker compose -f deploy/compose.yaml up -d --wait
make build
bin/fin-agent migrate
bin/fin-agent import-fixture evals/fixtures/replay-v1.json
bin/fin-agent account
```

按 UTC 2026-11-20 10:00:01，24 根小时 K 线均已收盘。BTC 合计 0.5，ETH 合计 2，USDT 合计 1,000。应读到 `valuation.managed_nav` 为 `35000`，BNB 位于 `valuation.outside_scope`。在同一终端运行以下命令查看健康、账户和快照索引。健康接口公开，业务读取需要刚才生成的令牌。[数据契约](../data-contracts.md)

```sh
bin/fin-agent serve &
api_pid=$!
curl --retry 10 --retry-connrefused -fsS http://127.0.0.1:8080/healthz
curl -fsS -H "Authorization: Bearer $FIN_API_TOKEN" http://127.0.0.1:8080/api/account
curl -fsS -H "Authorization: Bearer $FIN_API_TOKEN" http://127.0.0.1:8080/api/datasets
```

停止本次服务与数据库，保留命名卷、配置文件和快照目录。

```sh
kill "$api_pid"
wait "$api_pid"
docker compose -f deploy/compose.yaml stop
```

下次加载同一 `.env` 后启动原项目，可直接读回已有数据。下面的命令适用于刚才导入过的库。

```sh
docker compose -f deploy/compose.yaml up -d --wait
bin/fin-agent account
docker compose -f deploy/compose.yaml stop
```

## 升级已有回放库

1. 记录当前 Git 提交、配置、账户周期、持仓、未决意图与预留。停止该部署的操作服务、发送器和执行器，保留它们的运行目录。数据库在制作备份时保持运行。
2. 准备与服务端匹配的 PostgreSQL 17 客户端 `pg_dump`、`pg_restore`。使用 `backup-replay` 将数据库和所有登记的快照保存到新备份目录，保留 `manifest.json` 及部署配置。具体命令和源/目标参数见[备份与隔离恢复](../replay-backup.md)。
3. 在已检出的目标版本准备锁定依赖并执行 `make build`。加载原部署环境，在同一应用库执行 `bin/fin-agent migrate`，再核对账户周期、净值、两类快照 ID 和订单。已验证的升级从 024 到 025，再次迁移后仍为 25 行。按原运行目录恢复服务。[旧库与检查点实测](../verification/M7-T01.md)
4. 如需从备份回到先前状态，按下表从新的空库开始隔离恢复，并保留交易所独立账本。运维方先核对备份时点之后发生的订单和成交。[恢复状态与差异](../replay-backup.md)

## 故障时如何处理

| 观察到的状态 | 操作和退出条件 |
| --- | --- |
| `SUBMISSION_UNKNOWN`，或提交后失去回包 | 查看 `bin/fin-agent reconciliation` 和 `bin/fin-agent orders`，核对原意图、客户端订单号、账户周期与剩余预留。原服务目录的只读对账进程按既定计划查单，超过 60 秒会标记 `MANUAL_REVIEW_REQUIRED`。维持原单与原预留，直到核回外部效果。撤单需要已经确认的原订单映射。[未决查单](../replay-reconciliation.md) · [撤单核对](../replay-cancels.md) |
| 订单流断线、重复消息或停机期间成交 | 读 `reconciliation` 的连接状态、持久游标和独立账户核对结果，通过 `bin/fin-agent fills` 检查成交号、数量和手续费。核回成交后，还要等新鲜账户观察匹配才可缩减预留。[断线补采](../replay-stream.md) · [成交账本](../replay-fills.md) |
| 日内熔断或独立交易所账户重置 | 在同一周期核对基线、净值、开放订单和未决预留，再走人工预览及确认。实际账户已重置时，暂停旧周期，核对旧、新账本，并用该次复核哈希确认换期。恢复库若已处于 `RECOVERY_REQUIRED`，继续保持隔离。两种操作有各自的回执。[熔断恢复](../replay-drawdown.md) · [换期步骤](../replay-epochs.md) |
| 计算失败、清理未确认或执行器中断 | `JOB_ISOLATION_UNAVAILABLE` 时核对 Docker 实际资源限制。`JOB_CLEANUP_FAILED` 或 `JOB_RECOVERY_PENDING` 时读取 `/v1/quarantine` 和按 `run_id` 定位的回执。如果进程已经停止，从原运行目录重启。修复 Docker 可达性，核对独占输入归属，等到 `cleanup_status=CLEAN` 且容器与输入均已回收。[执行器排障](../compute-jobs.md) |
| 研究缺少快照、预算耗尽或调用已取消 | 用 `bin/fin-agent research-report RUN_ID` 和 `research-run RUN_ID` 读原始缺口、用量与终态。缺失快照按原 ID 从备份恢复。已有回执和预留估算留在该次研究中。[报告核验](../research-reports.md) · [证据回放](../research-evidence.md) |
| 恢复旧备份 | 备份须包括 PostgreSQL 转储、清单及对应行情和新闻文件，另行保管部署配置与凭据。停原发送器，保留独立交易所账本和原运行目录，向新的空库、独立快照目录执行 `restore-replay`。核对部署标记与库内隔离，再用 `review-restored-replay` 对原单、成交和费用。恢复端达到 `ISOLATED` 后继续只读核验。[备份、恢复和中断重试命令](../replay-backup.md) · [升级与恢复演练](../install-recovery.md) |

[已测表现与待验条件](results.md) · [当前架构决定](../decisions/0002-offline-system.md) · [阶段与原始证据](../milestones.md)
