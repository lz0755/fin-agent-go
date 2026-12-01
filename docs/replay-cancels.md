# 回放订单撤单

准备工程依赖后，运行 `make probe-cancels` 可在独立的 PostgreSQL 应用库、模拟交易所库和本机 Unix socket 上复现部分成交、撤单、日内熔断和进程重启。[离线验收](verification/M2-T05b.md)

## 操作

已有回放账户、已受理的模拟挂单和运行中的回放交易所时，使用同一份服务配置。服务从 `account_id` 和数据库取得活动周期，`owner_id` 须与原提案所有者一致。之前的只读配置也可以继续读取账户与订单。

```sh
bin/fin-agent orders
bin/fin-agent request-cancel 17 operator-cancel-17
bin/fin-agent reconcile-replay "$REPLAY_SOCKET" "$REPLAY_RUNTIME_DIR" --process-cancels
```

将示例中的 17 换成 `orders` 返回的 `intent_id`。第二条命令把人工请求写入数据库并返回请求编号。第三条命令持续核对并处理排队的撤单，持有单机发送器的同一份所有权。只需要观察交易所时，可使用原命令 `reconcile-replay SOCKET RUNTIME_DIR`。在另一终端再次运行 `orders` 查看结果。带 Bearer 令牌的 `GET /api/orders` 返回活动周期、意图总数及最新 100 笔记录。

| 撤单状态 | 含义 |
| --- | --- |
| `NONE` | 该意图没有撤单申请 |
| `REQUESTED` | 已入队。`CANCEL_CLAIMED` 表示发送器已持久登记本次唯一发送权 |
| `UNKNOWN` | 回包、归属或本地提交结果不确定。查询原始外部订单并保留预留 |
| `CONFIRMED` | 收到匹配的撤单回执或查得 CANCELED 终态。余款是否已经释放另见 `terminal_released_amount` |
| `REJECTED` | 交易所明确拒绝，或核对表明请求排队期间订单已经完整成交、过期 |

同一订单重复使用同一个请求键会返回原请求。已有进行中或已确认的请求时，其他键返回 `CANCEL_ALREADY_ACTIVE`。明确拒绝后，操作者可对仍开放的已知订单使用新键再次申请。结果未知时只做后续核对。若交易所仍显示开放，`UNKNOWN` 和预留将持续保留。

## 数量和时间

`intent_state` 显示原始提交的状态，`last_known_order_status` 显示最近已证实的委托状态，`cancel_state` 单独显示撤单状态。以限价 100 USDT 的 0.6 BTC 买单为例，初始预留为 60.06 USDT。先成交 0.2 BTC，核对后预留为 40.04 USDT。撤单途中再成交 0.1 BTC，则先记入这笔成交和费用，再释放余下的 30.03 USDT。两笔成交的实际净变化可从 `fills` 查询。

只有独立交易所终态、逐笔成交累计、两端余额与开放订单相符，费用可估值且观察新鲜，才结清剩余预留。回放委托缺少交易所终态时间，所以使用有效撤单回执的接收时刻或首次独立查到终态的时刻，要求账户观察的毫秒时间严格晚于该时刻。旧快照即使碰巧余额一致，也须等待新观察。成交和终态释放同次结算时使用同一事务，保留费用、释放资产与数量、对应核对编号。

操作台展示 `cancel_request_id` 和终态释放记录的 `release_check_id`。释放凭证存在时，可按 `terminal_released_amount`、`release_asset` 和核对编号追溯到账户观察。仅有撤单回执时，仍以 `reserved_amount` 为剩余预留。[浏览器受控演示](controlled-demo.md)

## 熔断期间

日内亏损达到 5% 后，确定未发送的 READY 买单按原条件终止。已知增仓挂单自动排入撤单队列。提交结果未知的买单继续按原客户端订单号查单，成功映射到本周期外部订单后再排队。已受理的卖单保留，人工限价减仓继续校验实际可卖数量。行情过期或存在其他未知提交时，已知挂单仍可申请撤销。执行撤单和释放额度分别记录。

迁移 012 会为升级前已经熔断的活动回放周期补登记尚有预留的已知增仓挂单。归档周期保留历史。已有完整成交结算和日初基线继续使用原凭证。[日内熔断](replay-drawdown.md)
