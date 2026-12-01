# M1 数据和只读 API

## 账户与时钟

服务从配置绑定环境和账户。回放数据来源为 `fixture_spot`，外部只读适配器绑定 `binance_spot_testnet`。配置不接受自定义 Broker URL。所有业务时间均为 UTC Unix 毫秒，日期基线采用 UTC 自然日。价格、数量和余额通过十进制字符串传递。输入支持至多 20 位整数和 18 位小数，估值内部保留精确结果。

`account/v1` 包含 observed_at、余额的 free 与 locked、开放订单及估值报价。受管净值为 USDT 总量加 BTC、ETH 总量各自乘以买卖中间价。挂单名义值不重复计入净值。范围外资产逐项保留原数量。首次有效快照提供基线起点，每个账户周期、UTC 日期最多一条。跨日错过零点时状态为 `RECONCILIATION_REQUIRED`；核对后可通过显式采集命令建立当日基线。普通重启沿用数据库中的 epoch、版本和基线。每个账户最多一个活动周期，底层保留历史周期的快照与基线；当前账户接口只读活动周期。M1 只维护基础视图；订单预留、熔断和已确认测试网重置由 M2 实现。

服务在账户行锁下拒绝回退观察时间。同一时间戳重放相同快照幂等，不同内容返回冲突。仅报价或采集时间变化不会推进 portfolio_version。每次估值重新检查余额、开放订单、报价来源和新鲜度。Testnet 快照和报价最大年龄均为 5 秒；回放在记录的时钟下校验。

迁移 006 将当前组合版本保存在活动账户周期上，并保留每次历史快照本身的版本。审批预留与余额变化在同一行锁下推进版本。持仓或挂单没有变化的新观察沿用当前版本。读取当前账户时返回当前组合版本，快照中的余额仍对应其记录时间。[提案事务契约](proposal-contract.md)

## 归档与重读

- `bars/v1` 在数据集信封中绑定 venue、symbol、timeframe 和 as_of。每行含 open_time、close_time、OHLC 与 volume。1h K 线从整点开始，收盘毫秒须严格小于 as_of。重复、缺口、未收盘、非法 OHLC 或成交量立即失败。
- `DatasetID` 是规范 JSON 字节的 SHA256。修改行、来源、版本或截止时间都会改变 ID。临时文件 fsync 后以同目录硬链接发布，再以 PostgreSQL 事务写索引。写入中断可以留下无索引的不可见文件，相同内容重试可完成索引。历史读取会检查文件哈希、Schema、来源、截止时间和行数。持久目录需要支持硬链接与目录 fsync。
- `news/v1` 保存原始搜索响应的完整字节，JSON 传输字段 `raw_response` 采用 base64。文章的 evidence_id 绑定 Provider、URL 和正文版本哈希，同一环境内的最早观察时间持久保存。列表记录本次 fetched_at，正文更新生成新版本。日期为 Provider 提供的字符串；可用时点以实际观察时间为准。M1 解析标题来源的数据但只对外返回来源、链接、摘录、哈希、提取状态和时间。应用不抓取原文链接。M4 支持在独立回放库保存经过校验的录制副本 `news/v2`，正式研究读取各快照固定的首次观察时间。[版本和核验](research-evidence.md)
- 行情与新闻文件从指定持久目录按 64 位十六进制 ID 重读。回放和外部模式各使用独立目录及数据库来源标识。历史查询没有联网补全路径。

## 读取接口

除健康检查外，每个请求需携带 `Authorization: Bearer <FIN_API_TOKEN>`。监听地址只接受回环 IP。列表最多返回最近的 100 项，以时间降序、ID 排序。只读接口接受路径所列字段，查询字符串会被拒绝。日志仅含服务端生成的请求 ID、路由模板和耗时。

| GET 路径 | 返回内容 |
| --- | --- |
| `/healthz` | 进程存活状态、运行模式 |
| `/api/datasets`、`/api/evidence` | 当前来源的归档元数据与 ID |
| `/api/datasets/{id}` | 经哈希和元数据验证的历史行情 |
| `/api/evidence/{id}` | 原始响应、来源和逐版本证据项 |
| `/api/quotes/{symbol}` | 白名单标的的最新已录制买卖价、数量、来源与接收时间 |
| `/api/account` | epoch 和版本、原快照、受管估值、范围外余额、基线和日内变化。回放环境另含首次熔断观察和触发日基线。[字段定义](replay-drawdown.md) |
| `/api/orders` | 活动回放周期内最新 100 笔订单意图、映射、撤单状态、剩余预留及终态释放额。[字段与命令](replay-cancels.md) |
| `/api/fills` | 当前回放账户周期内最近 100 笔入账成交、逐笔费用、累计已入账与已结算数量、各资产净变化和剩余预留。[口径与命令](replay-fills.md) |
| `/api/reconciliation` | 回放账户的最近账户核对、未决及人工核对总数、最近订单流观察和已提交投递游标。列表优先展示已升级的意图。旧备份导入后，`backup_recovery` 展示数据库隔离阶段，`startup.restore_gaps` 标识待核对订单和成交。[未决订单字段](replay-reconciliation.md) · [连接字段](replay-stream.md) · [恢复状态](replay-backup.md) |

领域错误返回 JSON 的 `error` 字段。未授权返回 401，格式或数据非法返回 400 `INVALID_DATA`，不存在的历史文件返回 404 `SNAPSHOT_MISSING`，哈希或索引损坏返回 409 `SNAPSHOT_CORRUPT`，过期报价或账户返回 409 `STALE_DATA`。命令行采集及写入可报告 `SCOPE_MISMATCH` 或 `OBSERVATION_CONFLICT`。路由和方法不匹配遵循 Go HTTP 的 404 和 405。

## 单次采集命令

默认集成测试只使用固定 HTTP 响应。下表为外部验收恢复后的人工入口，执行采集需显式选择 `-config deploy/testnet.json`。配置中的示例账户号需替换成实际测试 UID。真实密码和 Token 均经环境绑定注入。

| 子命令 | 实际调用和约束 |
| --- | --- |
| `capture-market` | GET exchangeInfo 确认现货、限价支持、tick、step 与最小名义金额，拉取截至上一整点的 48 根 K 线，保存报价。ticker/24hr 的 closeTime 是统计快照时间，received_at 是本机接收时间 |
| `capture-account` | 使用 `FIN_TESTNET_API_KEY` 和 `FIN_TESTNET_API_SECRET` 签名 GET account 和 openOrders，核对返回 UID，读取同环境报价，限制整次采集时间窗 |
| `capture-account --reconciled` | 在操作者核对后，为缺少有效日初数据的当天建立一次基线 |
| `capture-news QUERY` | 用 `FIN_TAVILY_KEY` 向固定 Tavily 搜索端点发起一次 basic 请求，保存本次真实接收时刻和原始字节 |

在 replay 账户完成一次换期后，余额观察绑定独立交易所的账户、周期和开户回执。可用 `import-replay-quotes FILE` 录入 JSON 数组，每项包含 `symbol`、`venue`、`bid`、`ask`、`bid_qty`、`ask_qty`、`source_time`、`received_at`。金额为十进制字符串，时间为 Unix 毫秒。搭配 `observe-replay SOCKET` 可记录同源账户的新快照。旧的未绑定账户文件不能覆盖新周期。[换期与历史查询](replay-epochs.md)

Testnet 和新闻客户端拒绝重定向。查询失败保留限流、鉴权、时钟偏差、服务不可用等原因。A 层协议验证只说明本地实现对冻结输入的行为。真实账户只读核验、真实新闻录制及模型费用核验均待执行。
