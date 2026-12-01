# 回放交易所重置与账户换期

交易所重置后可能重新使用订单号和成交号。同一账户的两个周期可以各有一笔 BTCUSDT 成交号 1。可用 `make probe-epochs` 复现这两笔交易，并分别查到各自的审批、数量、手续费和余额基线。[A14 验收记录](verification/M2-T06b.md)

## 暂停与核对

以下命令供有本机服务配置、服务目录及数据库访问权的操作人员使用。`owner_id` 来自服务配置。应用只连接本地 replay 数据库和 Unix socket。操作权限由服务账户和文件访问权限提供。本文的重置回执属于本地交易所夹具协议。Binance Testnet 实际可提供的重置证据保留至 C 层核验。换期仍由下列 CLI 命令执行。已登录的操作台会在换期后要求重新登录，账户概览只显示当前周期。[本机操作台](operator-console.md)

1. 发现重置迹象时停止原发送或撤单核对进程并等待退出。使用它原有的绝对服务目录和一个本次专用的请求键。只查不到一笔订单时，应继续按原 ClientOrderID 核对。系统保留未决预留。[未决订单操作](replay-reconciliation.md)

   ```sh
   bin/fin-agent -config "$CONFIG" begin-epoch-reset "$RUNTIME_DIR" "$KEY"
   bin/fin-agent -config "$CONFIG" epoch-status "$KEY"
   ```

   `PAUSED` 输出旧账户快照、净值、组合版本、待审提案数和各类未决项。原周期仍可读取，审批、账户更新、发送与撤单已暂停。服务端返回候选周期号，候选此时没有余额、基线或执行权限。相同请求键可跨进程重试。

2. 核对独立模拟交易所的重置记录和新账本。离线探针负责构造持久交易所、模拟重置并提供 socket。若在已有回放服务上运行，使用环境提供的 `OLD_SOCKET` 和 `NEW_SOCKET`。新账本应有正的受管净值、零锁定余额和空的订单、成交清单。持有 BTC 或 ETH 时，需先将同一回放环境的最新报价导入行情仓储。报价文件是 `evidence.Quote` 的 JSON 数组，字段见[行情数据契约](data-contracts.md)。有效期按服务端当前时间计算，为 5 秒。

   ```sh
   bin/fin-agent -config "$CONFIG" import-replay-quotes "$QUOTES_FILE"
   bin/fin-agent -config "$CONFIG" review-epoch-reset "$RUNTIME_DIR" "$KEY" "$OLD_SOCKET" "$NEW_SOCKET"
   ```

   当交易所保留旧历史时，程序比对两个独立账本的回执，列出旧单、逐笔成交与本地的差异。旧交易所明确记录 `PURGED` 的重置由新账本提供回执，包含前序账户、环境、周期及前序开户回执。此时可把 `OLD_SOCKET` 设为 `-`，输出的旧交易所清单为 `null`，本地证据继续保留。网络故障、空清单或单笔查无订单不足以证明发生重置。

3. 查看输出中的 `archive_findings`、新余额和 `opening_managed_nav`，将审阅通过的 `review_hash` 用于确认。

   ```sh
   bin/fin-agent -config "$CONFIG" confirm-epoch-reset "$RUNTIME_DIR" "$KEY" "$OLD_SOCKET" "$NEW_SOCKET" "$REVIEW_HASH"
   bin/fin-agent -config "$CONFIG" account
   ```

   确认会重读交易所证据。回执、新余额、开账净值或待核对的事实变化时，需重新审阅。历史审阅可以分页回查。数据库提交结果不确定时，用同一请求键查状态，并可带原哈希重试。如果仅有重置疑点，或恢复库已经处于 `RECOVERY_REQUIRED`，保留原暂停并继续核对。[备份隔离手册](replay-backup.md)

## 确认后的账本

| 旧周期的状态 | 原账本上的结果 |
| --- | --- |
| PENDING_APPROVAL | 保存原版本、载荷、哈希和失效审计。状态为 INVALIDATED_BY_RESET |
| 已证明未发送的 READY | 记入 ABORTED 与 VENUE_EPOCH_RESET，并记录释放的原币金额。如果旧交易所已有相同客户端订单号，继续暂停 |
| DISPATCHING 或 SUBMISSION_UNKNOWN | 保留原状态、ClientOrderID、预留与查询记录。交易所清空历史时逐项标记 VENUE_HISTORY_PURGED |
| ACKNOWLEDGED、已成交、已撤或原有熔断 | 订单、已记账的逐笔数量及手续费、基线和触发净值仍属于旧周期。仅在交易所查到的额外成交进入审阅差异 |

新周期的首份独立账户快照与 UTC 基线在同一事务写入。基线起点是实际开账时间，初始期间盈亏为零。后续账户观察使用 `observe-replay "$NEW_SOCKET"`。行情报价可单独更新。原 M1 回放文件未绑定周期，继续导入它时不能更新新账余额、报价或基线。

## 查历史

使用 `epoch-status "$KEY"` 获得前后两个周期号。`epoch-audit EPOCH KIND [AFTER]` 返回本账户指定周期的一页记录。类别可选 `proposals`、`orders`、`dispatch`、`fills`、`baselines`、`halts`、`reviews`。每页最多 100 行，若有 `next_after`，将其传给下一次调用。命令适用于活动与归档周期。

```sh
bin/fin-agent -config "$CONFIG" epoch-audit "$OLD_EPOCH" orders
bin/fin-agent -config "$CONFIG" epoch-audit "$OLD_EPOCH" fills
bin/fin-agent -config "$CONFIG" epoch-audit "$NEW_EPOCH" fills
```
