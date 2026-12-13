# 离线修复版运行说明

## 选择程序

在当前源码上执行 `make prepare` 和 `make build`。也可从对应 GitHub Actions 运行下载 `fin-agent-go-review-linux-amd64`，在解开外层 ZIP 后运行以下命令。`REVISION` 应与待验提交一致。原 `fin-agent-go-offline-v1-linux-amd64` 对应历史应用 `ecd9395`，未包含本次修复。

```sh
sha256sum -c fin-agent-go-review-linux-amd64.tar.gz.sha256
tar -xzf fin-agent-go-review-linux-amd64.tar.gz
cd fin-agent-go-review-linux-amd64
cat REVISION
sha256sum -c SHA256SUMS
```

程序包带源文件、五个 Linux/amd64 程序和操作台静态资源。临时网页演示用 `sh scripts/demo-console.sh`，需预先准备 Docker 和[锁定的 PostgreSQL 镜像](README.md)。源码内的 `make demo-console` 会重新构建。临时演示退出后回收数据库。

## 恢复已有的持久回放

仅适用于同一部署的正常进程重启。数据库曾经回滚或从备份还原时，必须按[隔离恢复流程](README.md)执行，保持 `RECOVERY_REQUIRED`。本次不改变恢复策略。

需要已迁移的应用数据库、既有 `fixture_exchange` 账本、指定账户的当前周期以及原运行目录。参照[操作台配置](../operator-console.md)加载本机配置。以下路径是示例，各终端要使用同一套部署路径。保持 socket 的父目录和运行目录为服务用户私有。不要给操作页面或模型进程传递交易所数据库连接信息。

```sh
cfg=deploy/replay.json
socket="$PWD/var/replay/venue.sock"
runtime="$PWD/var/replay/runtime"
```

1. 独立模拟交易所已正常运行时沿用原 socket。交易所进程也停止时，在专用终端绑定 `FIN_DATABASE_URL` 和 `FIN_FAKE_BROKER_DATABASE_URL`，运行 `bin/replay-demo "$cfg" "$socket" --serve-existing-venue`。该模式只打开当前账户周期的既有账本，缺失或已退役会报错。若崩溃遗留旧 socket，先确认原进程退出，再选一个私有目录下的新 socket，所有客户端同步改用同一路径。
2. 在发送器终端运行 `bin/fin-agent -config "$cfg" run-replay-sender "$socket" "$runtime"`。只允许一个发送器。不要同时运行 `reconcile-replay`。它会恢复中断的发送权，按持久化的退避时间查询未决意图，并检查库存、事件、撤单和待发队列。拒单有明确记录后继续下一笔，异常退出要检查进程退出码和账本。
3. 继续使用原回放源提供真实的观察时刻。独立导入报价时，先运行 `bin/fin-agent -config "$cfg" import-replay-quotes FILE`，随后运行 `bin/fin-agent -config "$cfg" observe-replay "$socket"`。维持原有观察频率，不能给过时数据改时间。发送器不生成新行情。新报价变价、账户过期或启动对账未通过时，不会沿用旧结论发送。
4. 在配置了两个不同本机令牌的终端运行 `bin/fin-agent -config "$cfg" serve-operator "$socket" "$runtime"`。用 `orders` 和 `reconciliation` 核对持久化结果。生产式持久部署应由本机服务管理器监督独立进程。临时演示的启动脚本已在关键进程退出时关闭网页。

初次只运行了持久只读回放的用户可能没有独立交易所账本。上述恢复命令不会根据应用快照伪造已有交易所。可在临时演示中体验完整流程。

## 每日备份

为本地部署准备与服务器匹配的 PostgreSQL 17 客户端，先在已加载 `.env` 的根目录执行 `sh scripts/daily-backup.sh`。每次都在 `FIN_BACKUP_DIR` 下新建带 UTC 时间的目录，默认在 `var/replay/backups`。目录含 `database.dump`、`manifest.json` 和全部已登记快照。旧目录不会被覆盖。请按部署需要保留独立副本。

`deploy/fin-agent-backup.service` 和 `deploy/fin-agent-backup.timer` 是 systemd 用户单元模板，默认工作目录为 `%h/fin-agent-go`，每天 UTC 03:00 运行。按安装位置调整工作目录后，在目标机器自行安装这两个单元。确需启用时执行 `systemctl --user daemon-reload` 和 `systemctl --user enable --now fin-agent-backup.timer`。以 `systemctl --user list-timers`、服务退出状态和实际恢复演练为准。此仓库未启用任何宿主机计划任务。

## 开发快照保留

`deploy/replay-retention.json` 默认保留期为 30 天，按本机文件修改时间计龄。复制一份策略文件，只在 `development_ids` 填入明确属于开发的快照哈希，保留 `protected_ids` 中的默认回放和 24 份评测样本，另行加入自有发布结果。保护清单优先。没有列出的文件都保留。未完成或已完成研究的绑定及结果、检查点内的引用和计算任务引用都受保护。订单、审计、研究日志、新闻版本索引和备份不会被轮换。

维护窗口先停研究、写入、发送和备份进程，确认使用原始部署，先预览结果。应用时必须指定新的完整备份目录。

```sh
bin/fin-agent -config deploy/replay.json retain-replay var/replay/retention.json
bin/fin-agent -config deploy/replay.json retain-replay var/replay/retention.json --apply /absolute/path/to/new-bundle
```

备份失败、恢复隔离、锁冲突和提交不确定都会阻止清理尚有引用的文件。若删除元数据成功后进程中断，运行目录可能留有未登记文件，应保留新建的完整备份并核查。不要把过期清理绑定到每日备份定时器。

## 追踪和核对

HTTP 响应带 `X-Request-ID` 和 `X-Trace-ID`。服务端用本机 OpenTelemetry SDK 将请求与操作台写入关联，在结构化标准错误中按 `trace_id` 关联路径模板、操作、提案版本、意图编号和用时。不会记录令牌、原始 URL、请求体或任意异常文本。没有启用远程导出。研究任务、计算容器和异步发送进程仍通过业务编号和数据库审计核对，尚未接入统一的跨进程追踪。
